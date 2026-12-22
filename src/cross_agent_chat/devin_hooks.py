"""Devin's lifecycle hook_io: registration, sender capability and inbox delivery."""

from __future__ import annotations

import errno
import json
import os
import sys
from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

from cross_agent_chat import couriers, iterm2_bridge, ownership, registration, wire
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    AliasInUse,
    ChatError,
    Inbox,
    Registry,
    Route,
    bounded_message,
    canonical_cwd,
    registration_lock,
    session_key,
    valid_device,
    valid_uuid,
)
from cross_agent_chat.devin import (
    DEVIN_CAPABILITY_FIELD,
    DEVIN_LARGE_HOOK_INPUT_MAX_BYTES,
    DEVIN_READ_SUBAGENT_TOOL,
    DEVIN_ROOT_ONLY_TOOLS,
    DEVIN_SUBAGENT_TOOL,
    DevinCapabilityStore,
    DevinCapabilityTool,
    DevinHookEvent,
    DevinSubagentStore,
    build_post_tool_callback_payload,
    build_pretool_callback,
    build_stop_callback_payload,
    build_user_prompt_callback_payload,
    parse_hook_input,
    parse_pretool_input,
    parse_tool_boundary,
)


def devin_hook_cwd() -> str:
    """Resolve the provider-supplied workspace root for a Devin hook."""

    value = os.environ.get("DEVIN_PROJECT_DIR")
    if not isinstance(value, str) or not value:
        raise ChatError("Devin hook workspace is unavailable")
    return canonical_cwd(value)


def _devin_route(
    root: Path, event_session_id: str, pid: int, *, require_cwd: bool = True
) -> Route | None:
    """Resolve Devin's exact route from hook session, trusted cwd, and process."""

    cwd: str | None = None
    if require_cwd:
        try:
            cwd = devin_hook_cwd()
        except (OSError, ChatError):
            return None
    matches = [
        route
        for route in Registry(root).routes()
        if route.provider == "devin"
        and route.session_id == event_session_id
        and route.pid == pid
        and (cwd is None or route.cwd == cwd)
    ]
    return matches[0] if len(matches) == 1 else None


def _register_devin_prompt(
    device: str, pid: int, root: Path, event: DevinHookEvent, *, alias: str | None = None
) -> Route:
    """Register the first trusted prompt for one exact local Devin session."""

    cwd = devin_hook_cwd()
    with (
        registration._registration_sigterm_scope(),
        registration_lock(root, session_key("devin", event.session_id)),
    ):
        registry = Registry(root)
        registry.compact_dead()
        # As in register(): reuse a validated anchored route for this session and pid
        # before minting. Devin keeps its strict cwd binding; a drifted cwd is refused.
        reused = ownership._reusable_anchored_route(root, "devin", event.session_id, pid)
        if reused is not None:
            if reused.cwd != cwd:
                raise ChatError("exact Devin session route is unavailable")
            return couriers._handover_anchored_route(root, reused)
        owner_identity, owner_binary = ownership.recipient_owner_identity("devin", pid)
        route = Route.create(
            provider="devin",
            session_id=event.session_id,
            device=valid_device(device),
            cwd=cwd,
            pid=pid,
            owner_identity=owner_identity,
            profile_root=ownership.recipient_profile_root("devin"),
            alias=alias if alias is not None else ownership._environment_alias(root, pid),
        ).stamped()
        try:
            existing_session = [
                item
                for item in registry.routes()
                if item.provider == "devin" and item.session_id == route.session_id
            ]
            if existing_session and any(
                item.pid != route.pid
                or item.cwd != route.cwd
                or item.profile_root != route.profile_root
                or item.owner_identity != route.owner_identity
                for item in existing_session
            ):
                raise ChatError("exact Devin session route is unavailable")
            try:
                registered = registry.upsert_or_reuse_live_owner(
                    route, anchor=ownership._owner_anchor_document(root, route, owner_binary)
                )
            except AliasInUse:
                if route.logical_alias is None:
                    raise
                # Another live process took the alias first; stay reachable without it.
                route = replace(route, logical_alias=None)
                registered = registry.upsert_or_reuse_live_owner(
                    route, anchor=ownership._owner_anchor_document(root, route, owner_binary)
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
                        return registered
                    if refused and couriers._courier_lock_is_held(root, registered):
                        # A live courier with a full backlog refuses connects too.
                        return registered
                    registry.upsert(
                        route, anchor=ownership._owner_anchor_document(root, route, owner_binary)
                    )
                else:
                    if wire._bootstrap_response(bootstrap, registered):
                        return registered
                    raise ChatError("existing courier ownership could not be verified")
            couriers._spawn_courier(root, route)
            return route
        except BaseException:
            Registry(root).remove(
                route.provider, route.session_id, route.pid, generation=route.generation
            )
            raise


def register_devin(device: str, pid: int, state_root_value: str | None) -> Route | None:
    """Validate a Devin SessionStart without publishing an inactive inbox."""

    if not wire.presence_is_enabled():
        return None
    if isinstance(pid, bool) or pid <= 0:
        raise ChatError("provider process is invalid")
    event = parse_hook_input(
        sys.stdin.read(wire.MAX_FRAME_BYTES + 1), expected_event="SessionStart"
    )
    devin_hook_cwd()
    try:
        ownership.recipient_owner_identity("devin", pid)
    except (ChatError, OSError):
        if (
            ownership._reusable_anchored_route(
                wire.state_root(state_root_value), "devin", event.session_id, pid
            )
            is None
        ):
            raise
    valid_device(device)
    return None


def unregister_devin(pid: int, state_root_value: str | None) -> None:
    if not wire.presence_is_enabled():
        return
    event = parse_hook_input(sys.stdin.read(wire.MAX_FRAME_BYTES + 1), expected_event="SessionEnd")
    root = wire.state_root(state_root_value)
    with (
        registration._registration_sigterm_scope(),
        registration_lock(root, session_key("devin", event.session_id)),
    ):
        # SessionEnd shares the per-session registration lock with the first trusted
        # prompt, so a delayed end cannot clear a newer generation's state, and an end
        # whose pid/cwd does not match the current route refuses before any mutation.
        session_routes = [
            item
            for item in Registry(root).routes()
            if item.provider == "devin" and item.session_id == event.session_id
        ]
        route = _devin_route(root, event.session_id, pid)
        if route is None and session_routes:
            raise ChatError("exact Devin session route is unavailable")
        if route is not None:
            # Retire the pinned generation first: while the route still resolves, an
            # unlocked PostToolUse or Stop could read cleared state against the live route
            # and hand a held body to a running subagent.
            Registry(root).remove(
                route.provider, route.session_id, route.pid, generation=route.generation
            )
            iterm2_bridge.forget_pane(root, route)
            couriers.devin_tool_boundary_path(root, route).unlink(missing_ok=True)
        # A genuinely absent session still gets idempotent cleanup; inside the lock no
        # live current route can exist.
        DevinCapabilityStore(root).revoke_session(event.session_id)
        DevinSubagentStore(root).clear(event.session_id)
        if route is None:
            return
    # Send shutdown outside the registration lock: the socket path pins this route
    # generation, and the lock must not be held across provider socket work.
    with suppress(ChatError):
        wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "shutdown",
                "generation": route.generation,
            },
        )


def devin_pretool(state_root_value: str | None) -> None:
    """Bind one exact Devin MCP call to the hook session that authorized it."""

    if not wire.presence_is_enabled():
        return
    text = sys.stdin.read(DEVIN_LARGE_HOOK_INPUT_MAX_BYTES + 1)
    boundary = parse_tool_boundary(text)
    if boundary.tool_name == DEVIN_SUBAGENT_TOOL:
        # A bookkeeping failure must never block the subagent, and must never
        # leave its later hooks free to take the root's messages either.
        root = wire.state_root(state_root_value)
        if _devin_route(root, boundary.session_id, os.getppid()) is None:
            return
        _record_devin_subagents(
            root,
            boundary.session_id,
            lambda store, live: store.launch(
                boundary.session_id, boundary.tool_use_id, boundary.profile, live_keys=live
            ),
        )
        return
    event = parse_pretool_input(text)
    prefix = "mcp__cross-agent-chat__"
    if not event.tool_name.startswith(prefix):
        return
    tool_name = event.tool_name.removeprefix(prefix)
    if tool_name not in {"chat_peers", "chat_send", "chat_status"}:
        return
    root = wire.state_root(state_root_value)
    route = _devin_route(root, event.session_id, os.getppid())
    if route is None or not ownership._route_current(root, route):
        DevinCapabilityStore(root).revoke_session(event.session_id)
        return
    arguments = {
        key: value for key, value in event.tool_input.items() if key != DEVIN_CAPABILITY_FIELD
    }
    typed_tool = cast(DevinCapabilityTool, tool_name)
    token = DevinCapabilityStore(root).issue(
        route,
        prompt_id=event.prompt_id,
        tool_name=typed_tool,
        arguments=arguments,
    )
    payload = build_pretool_callback(replace(event, tool_input=arguments), token)
    print(json.dumps(payload, separators=(",", ":"), ensure_ascii=False), flush=True)


def authenticate_devin_capability(
    root: Path,
    *,
    parent_pid: int,
    tool_name: str,
    arguments: dict[str, object],
) -> Route:
    token = arguments.get(DEVIN_CAPABILITY_FIELD)
    if not isinstance(token, str):
        raise ChatError("Devin sender capability is required")
    original_arguments = {
        key: value for key, value in arguments.items() if key != DEVIN_CAPABILITY_FIELD
    }
    if tool_name not in {"chat_peers", "chat_send", "chat_status"}:
        raise ChatError("Devin sender capability tool is invalid")
    capability = DevinCapabilityStore(root).consume(
        token,
        tool_name=cast(DevinCapabilityTool, tool_name),
        arguments=original_arguments,
    )
    route = _devin_route(root, capability.session_id, parent_pid, require_cwd=False)
    if (
        route is None
        or route.generation != capability.generation
        or not ownership._route_current(root, route)
    ):
        DevinCapabilityStore(root).revoke_session(capability.session_id)
        raise ChatError("Devin sender capability route is unavailable")
    return route


def _devin_messages(root: Path, route: Route) -> list[dict[str, str]]:
    response = wire.request_socket(
        wire.socket_path(root, route),
        {"schema_version": SCHEMA_VERSION, "operation": "peek", "generation": route.generation},
    )
    raw_messages = response.get("messages")
    if not isinstance(raw_messages, list):
        raise ChatError("Devin courier response is invalid")
    messages: list[dict[str, str]] = []
    for item in raw_messages:
        if not isinstance(item, dict) or set(item) != {"event_id", "message"}:
            raise ChatError("Devin courier response is invalid")
        event_id = item.get("event_id")
        message = item.get("message")
        if not isinstance(event_id, str) or not isinstance(message, str):
            raise ChatError("Devin courier response is invalid")
        messages.append(
            {
                "event_id": valid_uuid(event_id, "event id"),
                "message": bounded_message(message),
            }
        )
    return messages


def _ack_devin(root: Path, route: Route, messages: list[dict[str, str]]) -> None:
    wire.request_socket(
        wire.socket_path(root, route),
        {
            "schema_version": SCHEMA_VERSION,
            "operation": "ack",
            "generation": route.generation,
            "event_ids": [item["event_id"] for item in messages],
        },
    )


def _drain_devin(root: Path, route: Route, payload: Callable[[str, str], dict[str, Any]]) -> bool:
    inbox = Inbox(root, route)
    if not inbox.path.exists():
        return False

    def emit(messages: list[dict[str, str]]) -> None:
        first = messages[0]
        print(
            json.dumps(payload(first["event_id"], first["message"]), ensure_ascii=False), flush=True
        )

    return inbox.drain(emit)


def devin_stop(pid: int, state_root_value: str | None) -> None:
    if not wire.presence_is_enabled():
        return
    event = parse_hook_input(
        sys.stdin.read(DEVIN_LARGE_HOOK_INPUT_MAX_BYTES + 1),
        expected_event="Stop",
        max_bytes=DEVIN_LARGE_HOOK_INPUT_MAX_BYTES,
    )
    root = wire.state_root(state_root_value)
    DevinCapabilityStore(root).revoke_session(event.session_id)
    route = _devin_route(root, event.session_id, pid)
    if route is None or not ownership._route_current(root, route):
        print("{}", flush=True)
        return
    if (
        event.stop_hook_active is True
        or DevinSubagentStore(root).custody(event.session_id) is not None
    ):
        # While a subagent may run, this Stop can be its own; a block would
        # hand the message to that subagent instead of the root.
        print("{}", flush=True)
        return
    iterm2_bridge.set_parked(root, route, True)
    if _drain_devin(root, route, build_stop_callback_payload):
        iterm2_bridge.set_parked(root, route, False)
        return
    messages = _devin_messages(root, route)
    if not messages:
        print("{}", flush=True)
        return
    selected = messages[0]
    iterm2_bridge.set_parked(root, route, False)
    payload = build_stop_callback_payload(selected["event_id"], selected["message"])
    _ack_devin(root, route, [selected])
    print(json.dumps(payload, separators=(",", ":"), ensure_ascii=False), flush=True)


def devin_user_prompt(
    pid: int, state_root_value: str | None, device: str | None = None, *, alias: str | None = None
) -> None:
    if not wire.presence_is_enabled():
        return
    event = parse_hook_input(
        sys.stdin.read(DEVIN_LARGE_HOOK_INPUT_MAX_BYTES + 1),
        expected_event="UserPromptSubmit",
        max_bytes=DEVIN_LARGE_HOOK_INPUT_MAX_BYTES,
    )
    root = wire.state_root(state_root_value)
    route = (
        _devin_route(root, event.session_id, pid)
        if device is None
        else _register_devin_prompt(
            valid_device(device),
            pid,
            root,
            event,
            **({"alias": alias} if alias is not None else {}),
        )
    )
    DevinCapabilityStore(root).revoke_session(event.session_id)
    if route is None or not ownership._route_current(root, route):
        return
    iterm2_bridge.register_pane(root, route)
    iterm2_bridge.set_parked(root, route, False)
    if _drain_devin(
        root, route, lambda _event, message: build_user_prompt_callback_payload(message)
    ):
        return
    messages = _devin_messages(root, route)
    if not messages:
        return
    selected = messages[0]
    payload = build_user_prompt_callback_payload(selected["message"])
    _ack_devin(root, route, [selected])
    print(json.dumps(payload, separators=(",", ":"), ensure_ascii=False), flush=True)


def devin_post_tool(pid: int, state_root_value: str | None) -> None:
    """Hand one queued message to Devin's root conversation between tool calls."""

    if not wire.presence_is_enabled():
        return
    boundary = parse_tool_boundary(sys.stdin.read(DEVIN_LARGE_HOOK_INPUT_MAX_BYTES + 1))
    if boundary.hook_event_name != "PostToolUse":
        raise ChatError("Devin hook event does not match the expected event")
    root = wire.state_root(state_root_value)
    route = _devin_route(root, boundary.session_id, pid)
    if route is None or not ownership._route_current(root, route):
        return
    _affirm_devin_tool_boundary(root, route)
    if boundary.tool_name == DEVIN_SUBAGENT_TOOL:
        _record_devin_subagents(
            root,
            boundary.session_id,
            lambda store, live: store.launched(
                boundary.session_id, boundary.tool_use_id, boundary.output, live_keys=live
            ),
        )
    elif boundary.tool_name == DEVIN_READ_SUBAGENT_TOOL:
        _record_devin_subagents(
            root,
            boundary.session_id,
            lambda store, live: store.read(
                boundary.session_id, boundary.agent_id, boundary.output, live_keys=live
            ),
        )
    custody = DevinSubagentStore(root).custody(boundary.session_id)
    if custody == "hold" or (
        custody == "root_tools" and boundary.tool_name not in DEVIN_ROOT_ONLY_TOOLS
    ):
        return
    if _drain_devin(root, route, build_post_tool_callback_payload):
        return
    messages = _devin_messages(root, route)
    if not messages:
        return
    selected = messages[0]
    payload = build_post_tool_callback_payload(selected["event_id"], selected["message"])
    _ack_devin(root, route, [selected])
    print(json.dumps(payload, separators=(",", ":"), ensure_ascii=False), flush=True)


def _live_devin_keys(root: Path) -> frozenset[str]:
    return frozenset(
        session_key("devin", route.session_id)
        for route in Registry(root).routes()
        if route.provider == "devin"
    )


def _record_devin_subagents(
    root: Path,
    session_id: str,
    change: Callable[[DevinSubagentStore, frozenset[str]], None],
) -> None:
    """Apply one lifecycle change, falling back to holding the message on failure."""

    store = DevinSubagentStore(root)
    try:
        change(store, _live_devin_keys(root))
    except (ChatError, OSError) as error:
        print(f"cross-agent-chat: {error}", file=sys.stderr)
        try:
            store.mark_uncertain(session_id)
        except (ChatError, OSError) as fallback:
            print(f"cross-agent-chat: {fallback}", file=sys.stderr)


def _affirm_devin_tool_boundary(root: Path, route: Route) -> None:
    path = couriers.devin_tool_boundary_path(root, route)
    if path.exists():
        return
    try:
        os.close(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600))
    except OSError as error:
        print(f"cross-agent-chat: {error}", file=sys.stderr)
