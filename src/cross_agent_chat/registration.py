"""Register and remove Claude and Codex sessions."""

from __future__ import annotations

import errno
import os
import signal
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import replace
from pathlib import Path
from types import FrameType
from typing import cast

from cross_agent_chat import (
    claude_runtime,
    codex_daemon,
    core,
    couriers,
    hook_io,
    iterm2_bridge,
    ownership,
    wake,
    wire,
)
from cross_agent_chat.claude_runtime import ClaudeAgentUnlisted
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    AliasInUse,
    ChatError,
    CodexClient,
    Inbox,
    Provider,
    Registry,
    Route,
    logical_alias,
    registration_lock,
    session_key,
    valid_device,
    valid_session_id,
    valid_uuid,
)
from cross_agent_chat.native_helper import NativeHelperStore


class RegistrationInterrupted(SystemExit):
    """Interrupt one in-flight courier registration without retrying its health probe."""

    def __init__(self) -> None:
        super().__init__(143)


def _registration_sigterm(_signum: int, _frame: FrameType | None) -> None:
    raise RegistrationInterrupted()


@contextmanager
def _registration_sigterm_scope() -> Iterator[None]:
    """Convert SIGTERM to exact registration cleanup for one main-thread transaction."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = signal.signal(signal.SIGTERM, _registration_sigterm)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _native_claude_cwd(session_id: str) -> str | None:
    try:
        agents = claude_runtime.claude_agents(session_id, timeout=2.0)
    except TypeError as error:
        # Shims without the timeout parameter are retried without it.
        if "timeout" not in str(error):
            return None
        try:
            agents = claude_runtime.claude_agents(session_id)
        except (ChatError, TypeError):
            return None
    except ChatError:
        return None
    supported = [
        agent
        for agent in agents
        if agent["session_id"] == session_id and agent["kind"] in {"interactive", "background"}
    ]
    return supported[0]["cwd"] if len(supported) == 1 else None


def register(
    provider: str, device: str, pid: int, state_root_value: str | None, *, alias: str | None = None
) -> Route | None:
    if not wire.presence_is_enabled():
        return None
    if provider not in {"claude", "codex", "devin"}:
        raise ChatError("provider is invalid")
    if isinstance(pid, bool) or pid <= 0:
        raise ChatError("provider process is invalid")
    if provider == "claude":
        if hook_io._borrowed_claude_hook(pid):
            return None
        try:
            raw = hook_io.hook_input("SessionStart")
        except hook_io.ForeignHookInput:
            return None
    else:
        raw = hook_io.hook_input("SessionStart")
    session_id = valid_session_id(provider, cast(str, raw["session_id"]))
    root = wire.state_root(state_root_value)
    alias = alias if alias is not None else ownership._environment_alias(root, pid)
    if (provider == "codex" and hook_io._codex_child(raw)) or (
        provider == "claude" and raw.get("agent_id")
    ):
        return None
    if provider == "claude":
        # A top-level Claude hook can carry the same marker as a nested CLI.
        # A registered strict ancestor establishes the nesting, even when the
        # native inventory also lists the short-lived child as addressable.
        marked = claude_runtime.child_session()
        if any(
            marked or r.session_id != session_id
            for r in ownership._ancestor_routes(root, provider, pid)
        ):
            return None
        if alias and marked:
            try:
                claude_runtime.exact_agent(session_id, cast(str, raw["cwd"]))
            except ClaudeAgentUnlisted:
                # On /resume and /clear this hook runs before Claude's listing shows the
                # new session. A process Claude lists at all is then no hidden child.
                if (
                    raw.get("source") not in {"resume", "clear"}
                    or claude_runtime.session_of_process(pid) is None
                ):
                    return None
    shared_hook = False
    if provider == "codex":
        # Standalone sessions may outlive a stale daemon socket.
        with suppress(ChatError, OSError):
            shared_hook = codex_daemon.is_profile_daemon(
                ownership.recipient_profile_root("codex"), pid
            )
        if not shared_hook and sys.platform == "darwin":
            try:
                shared_hook = ownership._darwin_process_argv(pid)[1:2] == ["app-server"]
            except (ChatError, OSError):
                # Registration can proceed without binding an ambient alias/pane.
                shared_hook = True
    alias = None if shared_hook else alias
    try:
        try:
            route = register_route(
                provider,
                device,
                pid,
                root,
                session_id,
                cast(str, raw["cwd"]),
                alias,
                shared_hook=shared_hook,
            )
        except AliasInUse:
            if alias is None:
                raise
            # Another live process took the alias first; stay reachable without it.
            route = register_route(
                provider,
                device,
                pid,
                root,
                session_id,
                cast(str, raw["cwd"]),
                None,
                shared_hook=shared_hook,
            )
    except DetachedCodexClient:
        return None
    if not shared_hook and route.client is None:
        iterm2_bridge.register_pane(root, route)
    return route


class DetachedCodexClient(ChatError):
    """A shared hook cannot reacquire a closed client's mailbox."""


def _codex_launch_binaries(
    profile: Path, client_pid: int, client: Path, owner_pid: int, owner: Path
) -> bool:
    """Verify the mapped images belong to this profile's native packages."""
    if client.name != "codex" or owner.name != "codex":
        return False
    for pid, binary in ((client_pid, client), (owner_pid, owner)):
        st = binary.stat()
        if ownership._owner_image_vnode(pid) != (st.st_dev, st.st_ino):
            return False
    if client.samefile(owner):
        return True
    for binary, package in ((client, "standalone"), (owner, "app-server-daemon")):
        package_root = profile / "packages" / package / "releases"
        if not binary.is_relative_to(package_root):
            return False
        parts = binary.relative_to(package_root).parts
        if len(parts) not in (2, 3) or parts[1:] not in (("codex",), ("bin", "codex")):
            return False
        # Updates may leave the daemon and TUI on independent releases. Only
        # owner-controlled native install directories provide this exception.
        path = binary
        while True:
            metadata = path.lstat()
            if metadata.st_uid not in (0, os.getuid()) or metadata.st_mode & 0o022:
                return False
            if path == profile:
                break
            path = path.parent
    return True


def bind_codex_client(root: Path, device: str, thread_id: str, client_pid: int) -> Route:
    """Bind the launcher's correlated start/resume response to its native TUI."""
    if not wire.presence_is_enabled():
        raise ChatError("cross-agent-chat presence is disabled")
    alias = logical_alias(os.environ.get("CAC_ALIAS", ""))
    thread_id = valid_uuid(thread_id, "Codex thread id")
    profile = ownership.recipient_profile_root("codex")
    facts = core.process_facts(client_pid)
    if facts is None or facts.ppid != os.getppid() or os.getsid(client_pid) != os.getsid(0):
        raise ChatError("Codex client must be a live sibling in the launcher's session")
    _, binary = ownership.recipient_owner_identity("codex", client_pid, profile)
    argv = ownership._darwin_process_argv(client_pid)
    if (
        binary.name != "codex"
        or len(argv) < 3
        or argv[1] != "--remote"
        or not argv[2].startswith("unix:///")
        or (
            argv[0] != "codex"
            and not (
                Path(argv[0]).is_absolute() and Path(argv[0]).is_file() and binary.samefile(argv[0])
            )
        )
    ):
        raise ChatError("Codex client is not a native remote TUI")
    client = CodexClient(
        client_pid,
        facts.start_seconds,
        facts.start_microseconds,
        argv[2].removeprefix("unix://"),
        facts.ppid,
    )
    if not client.current(thread_id):
        raise ChatError("Codex launcher did not select this thread")
    pid, cwd = codex_daemon.read_launch_thread(profile, thread_id, client)
    identity, daemon_binary = ownership.recipient_owner_identity("codex", pid, profile)
    if (
        pid == client_pid
        or not _codex_launch_binaries(Path(profile), client_pid, binary, pid, daemon_binary)
        or not client.current(thread_id)
    ):
        raise ChatError("Codex client and daemon executable ownership did not match")
    route = register_route(
        "codex", device, pid, root, thread_id, cwd, alias, client=client, expected_identity=identity
    )
    Inbox(root, route).prepare()
    iterm2_bridge.register_pane(root, route)
    return route


def register_route(
    provider: str,
    device: str,
    pid: int,
    root: Path,
    session_id: str,
    cwd: str,
    alias: str | None,
    *,
    client: CodexClient | None = None,
    expected_identity: str | None = None,
    shared_hook: bool = False,
) -> Route:
    with (
        _registration_sigterm_scope(),
        registration_lock(root, session_key(cast(Provider, provider), session_id)),
    ):
        registry = Registry(root)
        if shared_hook:
            # A delayed hook also sees an inactive binding after compaction.
            bound = [
                prior
                for binding in (root / "aliases").glob("*.json")
                if (prior := registry.bound_alias(binding.stem)) is not None
                and prior.client is not None
                and prior.session_id == session_id
                and prior.pid == pid
            ]
            if bound:
                for prior in bound:
                    if ownership._route_current(root, prior):
                        return couriers._handover_anchored_route(root, prior)
                raise DetachedCodexClient("the launcher's Codex client is offline")
        registry.compact_dead()
        # Under the session lock, before any mint: a live route whose anchor validates is
        # reused with its generation even if the owner path was renamed or removed.
        # Otherwise the path-based check runs, and a missing path mints nothing.
        reused = ownership._reusable_anchored_route(root, provider, session_id, pid)
        if (
            reused is not None
            and reused.client == client
            and (expected_identity is None or reused.owner_identity == expected_identity)
            and reused.logical_alias == (logical_alias(alias) if alias else None)
        ):
            return couriers._handover_anchored_route(root, reused)
        owner_identity, owner_binary = ownership.recipient_owner_identity(provider, pid)
        if expected_identity is not None and owner_identity != expected_identity:
            raise ChatError("Codex daemon changed during launch binding")
        route = Route.create(
            provider=provider,
            session_id=session_id,
            device=valid_device(device),
            cwd=cwd,
            pid=pid,
            owner_identity=owner_identity,
            profile_root=ownership.recipient_profile_root(provider),
            alias=alias,
        ).stamped()
        if client is not None:
            route = replace(route, client=client)
        if (
            route.logical_alias
            and route.provider == "codex"
            and NativeHelperStore(root).is_helper_lineage(route)
        ):
            if client is not None:
                raise ChatError("a native helper cannot claim an original's Codex alias")
            route = replace(route, logical_alias=None)
        try:
            prior_cwd_drift = [
                item
                for item in registry.routes()
                if route.provider == "claude"
                and item.provider == route.provider
                and item.session_id == route.session_id
                and item.device == route.device
                and item.pid == route.pid
                and item.owner_identity == route.owner_identity
                and item.profile_root == route.profile_root
                and item.logical_alias == route.logical_alias
                and item.cwd != route.cwd
            ]
            prior_route = prior_cwd_drift[0] if len(prior_cwd_drift) == 1 else None
            registered = (
                prior_route
                if prior_route is not None
                else registry.upsert_or_reuse_live_owner(
                    route, anchor=ownership._owner_anchor_document(root, route, owner_binary)
                )
            )
            if registered != route:
                try:
                    bootstrap = wire.request_socket(
                        wire.socket_path(root, registered),
                        {
                            "schema_version": SCHEMA_VERSION,
                            "operation": "bootstrap",
                            "generation": registered.generation,
                        },
                        timeout=0.5,
                    )
                except ChatError as error:
                    cause = error.__cause__
                    missing = not wire.socket_path(root, registered).exists()
                    refused = isinstance(cause, OSError) and cause.errno == errno.ECONNREFUSED
                    if not missing and not refused:
                        # A busy courier may still own an accepted provider effect. A
                        # health timeout is not evidence authorizing queue replacement.
                        return registered
                    if refused and couriers._courier_lock_is_held(root, registered):
                        # A live courier with a full backlog refuses connects too.
                        return registered
                    registry.upsert(
                        route, anchor=ownership._owner_anchor_document(root, route, owner_binary)
                    )
                else:
                    if wire._bootstrap_response(bootstrap, registered):
                        native_cwd = (
                            _native_claude_cwd(route.session_id)
                            if prior_route is not None
                            else None
                        )
                        if prior_route is not None and native_cwd == route.cwd:
                            registry.upsert(
                                route,
                                anchor=ownership._owner_anchor_document(root, route, owner_binary),
                            )
                            couriers._spawn_courier(root, route)
                            return route
                        return registered
                    raise ChatError("existing courier ownership could not be verified")
            couriers._spawn_courier(root, route)
            return route
        except BaseException:
            Registry(root).remove(
                route.provider, route.session_id, route.pid, generation=route.generation
            )
            raise


def cut_off_sessions(root: Path) -> list[Route]:
    """Live sessions no message can reach, because their courier has died."""
    return [
        route
        for route in Registry(root).routes()
        if couriers.courier_is_dead(root, route) and ownership._route_current(root, route)
    ]


def revive_couriers(root: Path) -> list[str]:
    """Start the courier of every live session again whose courier has died; name those sessions.

    A courier runs as long as its session, so only a crash or a stray kill ends one early. The
    session does not notice, and until it starts again nothing can reach it.
    """
    revived: list[str] = []
    for route in cut_off_sessions(root):
        with registration_lock(root, session_key(route.provider, route.session_id)):
            # Meanwhile the session may have ended, or its own hook may have started a courier.
            if route not in cut_off_sessions(root):
                continue
            try:
                couriers._handover_anchored_route(root, route)
            except ChatError as error:
                print(f"courier of {route.alias} could not start again: {error}", file=sys.stderr)
            else:
                revived.append(route.logical_alias or route.alias)
    return revived


def unregister(provider: str, pid: int, state_root_value: str | None) -> None:
    if not wire.presence_is_enabled():
        return
    if provider not in {"claude", "codex", "devin"}:
        raise ChatError("provider is invalid")
    if isinstance(pid, bool) or pid <= 0:
        raise ChatError("provider process is invalid")
    if provider == "claude":
        if hook_io._borrowed_claude_hook(pid):
            return
        try:
            raw = hook_io.hook_input("SessionEnd")
        except hook_io.ForeignHookInput:
            return
    else:
        raw = hook_io.hook_input("SessionEnd")
    root = wire.state_root(state_root_value)
    session_id = cast(str, raw["session_id"])
    cwd = cast(str, raw["cwd"])
    cwd_unavailable = raw.get("_cwd_unavailable") is True
    session_routes = [
        route
        for route in Registry(root).routes()
        if route.provider == provider and route.session_id == session_id and route.pid == pid
    ]
    routes = [route for route in session_routes if cwd_unavailable or route.cwd == cwd]
    if not routes and not session_routes:
        return
    if len(routes) != 1:
        raise ChatError("exact session route is unavailable")
    route = routes[0]
    if route.client is not None and route.client.current(route.session_id):
        return
    end_route(root, route)


def end_route(root: Path, route: Route) -> None:
    """Take an ended session off the peer list and stop its courier."""
    Registry(root).remove(route.provider, route.session_id, route.pid, generation=route.generation)
    wake.forget(root, route)
    try:
        wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "shutdown",
                "generation": route.generation,
            },
        )
    except ChatError:
        return
