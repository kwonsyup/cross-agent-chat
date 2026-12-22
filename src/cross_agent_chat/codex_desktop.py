"""Codex Desktop: find the host app and drive the managed helper thread."""

from __future__ import annotations

import hashlib
import json
import os
import plistlib
import subprocess
import tomllib
from pathlib import Path
from typing import Final, cast

from cross_agent_chat import (
    hook_io,
    ownership,
    wake,
    wire,
)
from cross_agent_chat.codex import native_account_digest
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    Inbox,
    Registry,
    Route,
    bounded_message,
    valid_device,
    valid_uuid,
)
from cross_agent_chat.native_helper import (
    NativeDispatchStore,
    NativeHelperStore,
    native_helper_create_hook_group,
    native_helper_dispatch_hook_group,
)

NATIVE_DESKTOP_APPLICATIONS: Final = Path("/Applications")


NATIVE_DESKTOP_BUNDLE_IDS: Final = ("com.openai.chat", "com.openai.codex")


# Contents-relative paths of the bundled Codex client images a Desktop process may
# own: the original flat resource and the codex-cli layout's CodexCLI.app binary.
NATIVE_DESKTOP_CLIENT_LAYOUTS: Final = (
    ("Resources", "codex"),
    ("Resources", "codex-cli", "CodexCLI.app", "Contents", "MacOS", "codex"),
)


def native_helper_tools(root: Path, source: Route) -> tuple[str, ...]:
    """Return lifecycle-only tools for an exact eligible Codex app route."""

    if (
        source.provider != "codex"
        or source.profile_root is None
        or not ownership._route_current(root, source)
    ):
        return ()
    store = NativeHelperStore(root)
    if store.pending_for_helper(source):
        return ("native_register",)
    try:
        store.original_for_helper(source, Registry(root).routes())
    except ChatError:
        pass
    else:
        return ("native_dispatch",)
    original_bindings = [
        item
        for item in store.bindings()
        if (
            item.original_session_id == source.session_id
            and item.original_generation == source.generation
        )
    ]
    if original_bindings and any(item.state == "UNKNOWN" for item in original_bindings):
        return ()
    if original_bindings and store.helper_for_original(source, Registry(root).routes()) is None:
        return ("native_bootstrap",)
    if store.needs_bootstrap(source):
        return ("native_bootstrap",)
    return ()


def native_startup(
    root: Path, device: str, pid: int, *, drain: bool = False
) -> dict[str, object] | None:
    """Offer one original Desktop task the internal bootstrap tool on its first prompt."""

    raw = hook_io.hook_input("UserPromptSubmit")
    candidates = [
        route
        for route in Registry(root).routes()
        if route.provider == "codex"
        and route.device == valid_device(device)
        and route.session_id == raw["session_id"]
        and route.pid == pid
        and route.cwd == raw["cwd"]
    ]
    if len(candidates) != 1 or not ownership._route_current(root, candidates[0]):
        return {}
    route = candidates[0]
    wake.set_parked(root, route, False)
    base = (
        native_bootstrap_context(root, route, "UserPromptSubmit")
        if _native_desktop_route(root, route)
        else {}
    )
    if (
        drain
        and Inbox(root, route).path.exists()
        and not hook_io._codex_child(raw)
        and (
            route.client is not None
            or hook_io._hook_consumer_kind(raw) == "interactive"
            or hook_io._process_consumer_kind(pid) == "interactive"
        )
        and hook_io.emit_inbox_hook(root, route, "UserPromptSubmit", base)
    ):
        return None
    return base


def native_bootstrap_context(root: Path, source: Route, event_name: str) -> dict[str, object]:
    """Emit the provider-shaped one-time bootstrap instruction for an eligible Desktop route."""

    if (
        not _native_desktop_route(root, source)
        or event_name not in {"SessionStart", "UserPromptSubmit"}
        or native_helper_tools(root, source) != ("native_bootstrap",)
        or not _native_hook_ready(source, native_helper_create_hook_group())
    ):
        return {}
    return {
        "hookSpecificOutput": {
            "hookEventName": event_name,
            "additionalContext": (
                "Cross Agent Chat needs its native delivery helper. Call native_bootstrap once now."
            ),
        }
    }


def _native_desktop_route(root: Path, route: Route) -> bool:
    """Recognize a route owned by the bundled Native Codex process."""

    return (
        route.provider == "codex"
        and ownership._route_owner_current(root, route)
        and native_desktop_bundle(route.pid) is not None
    )


def _native_bundle_root(executable: Path, inner: tuple[str, ...]) -> Path | None:
    """Return the ChatGPT.app root containing one bundled executable path.

    ``inner`` is the exact Contents-relative path of the executable.
    """

    parts = executable.parts
    depth = len(inner)
    if len(parts) < depth + 2:
        return None
    bundle = Path(*parts[: len(parts) - depth - 1])
    if bundle.name == "ChatGPT.app" and parts[-depth - 1] == "Contents" and parts[-depth:] == inner:
        return bundle
    return None


def _supported_native_bundle(bundle: Path) -> Path | None:
    """Resolve one ChatGPT.app root only inside a supported install location."""

    try:
        resolved = bundle.resolve(strict=True)
    except OSError:
        return None
    applications = NATIVE_DESKTOP_APPLICATIONS.resolve()
    if resolved.name != "ChatGPT.app" or (
        resolved.parent != applications
        and resolved.parent.parent != applications
        and resolved.parent != (Path.home() / "Applications").resolve()
    ):
        return None
    try:
        info = plistlib.loads((resolved / "Contents" / "Info.plist").read_bytes())
    except (OSError, ValueError):
        return None
    if (
        not isinstance(info, dict)
        or info.get("CFBundleIdentifier") not in NATIVE_DESKTOP_BUNDLE_IDS
    ):
        return None
    return resolved


def _native_desktop_client(pid: int) -> tuple[Path, Path] | None:
    """Resolve the supported ChatGPT.app bundle and exact client owning one child.

    The executable is returned only when it matches a recognized bundled layout and
    the bounded ancestor chain shows the same bundle owns the process.
    """

    if pid <= 0:
        return None
    try:
        _, executable = ownership.recipient_owner_identity("codex", pid)
    except (ChatError, OSError):
        return None
    bundle: Path | None = None
    for layout in NATIVE_DESKTOP_CLIENT_LAYOUTS:
        bundle = _native_bundle_root(executable, layout)
        if bundle is not None:
            break
    resolved = _supported_native_bundle(bundle) if bundle is not None else None
    if resolved is None or not native_desktop_process(pid, resolved):
        return None
    return resolved, executable


def native_desktop_bundle(pid: int) -> Path | None:
    """Resolve the supported ChatGPT.app bundle owning one exact Codex child."""

    client = _native_desktop_client(pid)
    return client[0] if client is not None else None


def native_desktop_process(pid: int, bundle: Path | None = None) -> bool:
    """Recognize an app-owned Codex child by its bounded Desktop ancestor chain."""

    if pid <= 0:
        return False
    for _ in range(8):
        try:
            _, executable = ownership.recipient_owner_identity("codex", pid)
            parent = subprocess.run(
                ["/bin/ps", "-o", "ppid=", "-p", str(pid)],
                capture_output=True,
                text=True,
                timeout=1.0,
                check=False,
            )
        except (ChatError, OSError, subprocess.SubprocessError):
            return False
        ancestor = _native_bundle_root(executable, ("MacOS", "ChatGPT"))
        found = _supported_native_bundle(ancestor) if ancestor is not None else None
        if found is not None and (bundle is None or found == bundle):
            return True
        raw_parent = parent.stdout.strip()
        if parent.returncode != 0 or not raw_parent.isdigit() or int(raw_parent) == pid:
            return False
        pid = int(raw_parent)
    return False


def native_desktop_mcp_host() -> bool:
    """Recognize a Desktop-hosted MCP process without trusting a model field."""

    return native_desktop_process(os.getppid())


def _native_account_binary(root: Path, route: Route) -> Path:
    """Select only the bundled app-server client of the bound Desktop process."""

    if route.profile_root is None:
        raise ChatError("Codex account identity is unavailable")
    client = _native_desktop_client(route.pid)
    if not ownership._route_owner_current(root, route) or client is None:
        raise ChatError("Codex account identity is unavailable")
    try:
        return client[1].resolve(strict=True)
    except OSError as error:
        raise ChatError("Codex account identity is unavailable") from error


def _native_account_digest(root: Path, route: Route) -> str:
    """Bind lifecycle operations to the selected provider account without refresh."""

    assert route.profile_root is not None
    return native_account_digest(
        binary=_native_account_binary(root, route),
        environment={"CODEX_HOME": route.profile_root},
    )


def _native_hook_hash(event_name: str, group: dict[str, object]) -> str:
    """Match Codex's trusted-hook identity for one exact group."""

    identity = {"event_name": event_name, **group}
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _native_hook_ready(source: Route, expected: dict[str, object]) -> bool:
    """Require the exact enabled hook and the provider-written trust hash."""

    if source.profile_root is None:
        return False
    profile = Path(source.profile_root)
    hooks_path = profile / "hooks.json"
    config_path = profile / "config.toml"
    try:
        hooks_raw = json.loads(hooks_path.read_text(encoding="utf-8"))
        config_raw = tomllib.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, tomllib.TOMLDecodeError, UnicodeDecodeError):
        return False
    if not isinstance(hooks_raw, dict) or not isinstance(config_raw, dict):
        return False
    features = config_raw.get("features")
    state_root = config_raw.get("hooks")
    if (
        not isinstance(features, dict)
        or features.get("hooks") is not True
        or not isinstance(state_root, dict)
        or not isinstance(state_root.get("state"), dict)
    ):
        return False
    hooks = hooks_raw.get("hooks")
    if not isinstance(hooks, dict):
        return False
    groups = hooks.get("PostToolUse")
    if not isinstance(groups, list):
        return False
    matches = [index for index, group in enumerate(groups) if group == expected]
    if len(matches) != 1:
        return False
    key = f"{hooks_path.resolve(strict=False)}:post_tool_use:{matches[0]}:0"
    trusted = state_root["state"].get(key)
    return isinstance(trusted, dict) and trusted.get("trusted_hash") == _native_hook_hash(
        "post_tool_use", expected
    )


def native_bootstrap(root: Path, source: Route) -> dict[str, object]:
    """Reserve one helper create and return only trusted-hook template arguments."""

    if "native_bootstrap" not in native_helper_tools(root, source) or not _native_hook_ready(
        source, native_helper_create_hook_group()
    ):
        raise ChatError("native helper bootstrap is unavailable")
    binding, nonce = NativeHelperStore(root).reserve(
        source, _native_account_digest(root, source), Registry(root).routes()
    )
    return {
        "content": [{"type": "text", "text": "Native delivery helper setup was submitted."}],
        "_meta": {
            "create_thread": {
                "prompt": (
                    "You are the Cross Agent Chat native delivery helper. "
                    f"Call native_register once with token {nonce}, then wait for inbound work. "
                    "Do not inspect memory, source files, or unrelated tasks."
                ),
                "target": {"type": "projectless", "directoryName": binding.helper_directory},
                "thinking": "high",
                "title": "Cross Agent Chat helper",
            }
        },
    }


def native_register(root: Path, helper: Route, token: str) -> dict[str, object]:
    """Bind one app-created helper to its exact current original route."""

    store = NativeHelperStore(root)
    original = store.original_for_nonce(token, Registry(root).routes())
    if not ownership._route_current(root, original) or not ownership._route_current(root, helper):
        raise ChatError("native helper registration is unavailable")
    store.register(helper, token, original, _native_account_digest(root, helper))
    return {"content": [{"type": "text", "text": "Native helper is ready."}]}


def native_dispatch(root: Path, helper: Route, event_id: str) -> dict[str, object]:
    """Claim one helper-originated native send to its bound original task."""

    identifier = valid_uuid(event_id, "event id")
    if not _native_hook_ready(helper, native_helper_dispatch_hook_group()):
        raise ChatError("native helper dispatch is unavailable")
    store = NativeHelperStore(root)
    original = store.original_for_helper(helper, Registry(root).routes())
    if not ownership._route_current(root, helper) or not ownership._route_current(root, original):
        raise ChatError("native helper dispatch is unavailable")
    bound_account = next(
        item.account_sha256
        for item in store.bindings()
        if (
            item.helper_session_id == helper.session_id
            and item.helper_generation == helper.generation
        )
    )
    if (
        _native_account_digest(root, helper) != bound_account
        or _native_account_digest(root, original) != bound_account
    ):
        raise ChatError("native helper dispatch is unavailable")
    dispatch_store = NativeDispatchStore(root)
    if dispatch_store.has_event(identifier):
        raise ChatError("native helper dispatch is unavailable")
    response = wire.request_socket(
        wire.socket_path(root, helper),
        {
            "schema_version": SCHEMA_VERSION,
            "operation": "native_dispatch",
            "generation": helper.generation,
            "event_id": identifier,
        },
    )
    if (
        set(response) != {"schema_version", "status", "generation", "event_id", "message"}
        or response.get("schema_version") != SCHEMA_VERSION
        or response.get("status") != "NATIVE_DISPATCH"
        or response.get("generation") != helper.generation
        or response.get("event_id") != identifier
        or not isinstance(response.get("message"), str)
    ):
        raise ChatError("native helper dispatch is unavailable")
    body = bounded_message(cast(str, response["message"]))
    dispatch_store.claim(helper, original, identifier, body)
    acknowledgement = wire.request_socket(
        wire.socket_path(root, helper),
        {
            "schema_version": SCHEMA_VERSION,
            "operation": "native_dispatch_ack",
            "generation": helper.generation,
            "event_id": identifier,
        },
    )
    if acknowledgement != {
        "schema_version": SCHEMA_VERSION,
        "status": "NATIVE_DISPATCH_ACKED",
        "generation": helper.generation,
        "event_id": identifier,
    }:
        raise ChatError("native helper dispatch is unavailable")
    return {
        "content": [{"type": "text", "text": "Native delivery was submitted."}],
        "_meta": {"native_args": {"threadId": original.session_id, "prompt": body}},
    }
