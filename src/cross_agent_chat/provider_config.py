"""The hooks and MCP entries Cross Agent Chat owns in each provider's configuration."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import shlex
from collections.abc import MutableMapping
from pathlib import Path
from typing import Any, Final, cast

import tomlkit
from tomlkit.exceptions import TOMLKitError

from cross_agent_chat.agy import HOOK_OPERATIONS as AGY_HOOK_OPERATIONS
from cross_agent_chat.config_files import SettingsError, _json_object
from cross_agent_chat.grok import HOOK_OPERATIONS as GROK_HOOK_OPERATIONS
from cross_agent_chat.native_helper import (
    NATIVE_BOOTSTRAP_MATCHER,
    NATIVE_CREATE_TOOL,
    NATIVE_DISPATCH_MATCHER,
    NATIVE_DISPATCH_TOOL,
    NATIVE_HOOK_SERVER,
    NATIVE_HOOK_TIMEOUT_SECONDS,
    NATIVE_HOOK_TYPE,
    NATIVE_QUEUE_ENV_VALUE,
    NATIVE_QUEUE_ENV_VAR,
    native_helper_create_hook_group,
    native_helper_dispatch_hook_group,
)
from cross_agent_chat.wire import MCP_TOOL_TIMEOUT_SECONDS

SERVER_NAME: Final = "cross-agent-chat"


OWNED_MCP_TOOLS: Final[tuple[str, ...]] = ("chat_peers", "chat_send", "chat_status")


OWNED_TOML_START: Final = "# cross-agent-chat:start"


OWNED_TOML_END: Final = "# cross-agent-chat:end"


# The PreToolUse hook binds CAC tool calls and records subagent launches.
DEVIN_PRETOOL_MATCHER: Final = (
    "^(mcp__cross-agent-chat__(chat_peers|chat_send|chat_status)|run_subagent)$"
)


REGISTRATION_HOOK_TIMEOUT_SECONDS: Final = 30


# Operators once guarded an owned Claude hook command with an early exit so Devin's
# imported invocation stayed silent. The runtime detects that invocation itself,
# so the guarded command is still owned and replaced like any managed entry.
_DEVIN_ENV_GUARD_PREFIX: Final = re.compile(
    r"^\[\s+-n\s+\"?\$\{?DEVIN_PROJECT_DIR\}?\"?\s+\]\s*&&\s*exit\s+0\s*;?\s*"
)


def _hook_command(
    executable: Path,
    provider: str,
    device: str,
    event: str,
    *,
    codex_native_queue: bool = False,
) -> str:
    binary = shlex.quote(str(executable))
    if provider == "grok":
        operation = GROK_HOOK_OPERATIONS[event]
        return f'{binary} _grok-{operation} --device {shlex.quote(device)} --pid "$PPID"'
    native_queue = (
        f"{NATIVE_QUEUE_ENV_VAR}={NATIVE_QUEUE_ENV_VALUE} "
        if provider == "codex" and codex_native_queue
        else ""
    )
    if event == "SessionStart":
        command = (
            f"{native_queue}{binary} _register --provider {provider} "
            f"--device {shlex.quote(device)} "
            '--pid "$PPID"'
        )
        return command + " >/dev/null" if provider == "devin" else command
    if event == "SessionEnd":
        if provider == "devin":
            return f'{binary} _unregister --provider devin --pid "$PPID" >/dev/null'
        return f'{native_queue}{binary} _unregister --provider {provider} --pid "$PPID" >/dev/null'
    if (provider == "claude" and event in {"PostToolUse", "UserPromptSubmit", "Stop"}) or (
        provider == "codex" and event == "PostToolUse"
    ):
        return f'{binary} _drain --provider {provider} --event {event} --pid "$PPID"'
    if provider == "codex" and event == "Stop":
        return f'{native_queue}{binary} _codex-stop --pid "$PPID"'
    if provider == "codex" and event == "UserPromptSubmit":
        return f'{binary} _native-startup --device {shlex.quote(device)} --pid "$PPID"'
    if provider == "devin" and event == "Stop":
        return f'{binary} _devin-stop --pid "$PPID"'
    if provider == "devin" and event == "UserPromptSubmit":
        return f'{binary} _devin-prompt --device {shlex.quote(device)} --pid "$PPID"'
    if provider == "devin" and event == "PreToolUse":
        return f"{binary} _devin-pretool"
    if provider == "devin" and event == "PostToolUse":
        return f'{binary} _devin-posttool --pid "$PPID"'
    raise SettingsError("unsupported provider hook")


def _owned_hook(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    hooks = value.get("hooks")
    if not isinstance(hooks, list) or len(hooks) != 1 or not isinstance(hooks[0], dict):
        return False
    hook = hooks[0]
    if hook.get("type") == NATIVE_HOOK_TYPE and (
        (
            value.get("matcher") == NATIVE_BOOTSTRAP_MATCHER
            and hook.get("server") == NATIVE_HOOK_SERVER
            and hook.get("tool") == NATIVE_CREATE_TOOL
        )
        or (
            value.get("matcher") == NATIVE_DISPATCH_MATCHER
            and hook.get("server") == NATIVE_HOOK_SERVER
            and hook.get("tool") == NATIVE_DISPATCH_TOOL
        )
        or (
            "matcher" not in value
            and hook.get("server") == SERVER_NAME
            and hook.get("tool") == "native_bootstrap"
        )
    ):
        return True
    command = hook.get("command")
    if not isinstance(command, str):
        return False
    command = _DEVIN_ENV_GUARD_PREFIX.sub("", command)
    try:
        tokens = shlex.split(command)
    except ValueError:
        return False
    if tokens and tokens[0] == f"{NATIVE_QUEUE_ENV_VAR}={NATIVE_QUEUE_ENV_VALUE}":
        tokens = tokens[1:]
    return (
        len(tokens) >= 2
        and Path(tokens[0]).name == SERVER_NAME
        and tokens[1]
        in {
            "_register",
            "_drain",
            "_unregister",
            "_codex-stop",
            "_devin-stop",
            "_devin-prompt",
            "_devin-pretool",
            "_devin-posttool",
            "_native-startup",
            *(f"_grok-{operation}" for operation in GROK_HOOK_OPERATIONS.values()),
        }
    )


def _devin_env_guarded(value: object) -> bool:
    """Whether a hook entry still carries the old DEVIN_PROJECT_DIR early-exit guard."""

    if not isinstance(value, dict):
        return False
    hooks = value.get("hooks")
    if not isinstance(hooks, list) or not hooks or not isinstance(hooks[0], dict):
        return False
    command = hooks[0].get("command")
    return isinstance(command, str) and _DEVIN_ENV_GUARD_PREFIX.match(command) is not None


def _owned_hook_native_queue(value: object) -> bool:
    if not _owned_hook(value):
        return False
    if not isinstance(value, dict):
        return False
    hooks = value.get("hooks")
    if not isinstance(hooks, list) or not hooks or not isinstance(hooks[0], dict):
        return False
    command = hooks[0].get("command")
    if not isinstance(command, str):
        return False
    command = _DEVIN_ENV_GUARD_PREFIX.sub("", command)
    try:
        tokens = shlex.split(command)
    except ValueError:
        return False
    return bool(tokens) and tokens[0] == f"{NATIVE_QUEUE_ENV_VAR}={NATIVE_QUEUE_ENV_VALUE}"


def codex_native_queue_installed(hooks_path: Path) -> bool:
    """Whether Codex's own SessionStart hook turns the native queue on."""
    try:
        events = _json_object(hooks_path).get("hooks")
    except SettingsError:
        return False
    groups = events.get("SessionStart") if isinstance(events, dict) else None
    owned = [item for item in groups if _owned_hook(item)] if isinstance(groups, list) else []
    return len(owned) == 1 and _owned_hook_native_queue(owned[0])


def _hook_timeout(provider: str, event: str) -> int:
    if event in {"SessionEnd", "Stop"}:
        return 3
    if (provider, event) in {
        ("claude", "SessionStart"),
        ("devin", "SessionStart"),
        ("devin", "UserPromptSubmit"),
        ("grok", "SessionStart"),
        ("grok", "UserPromptSubmit"),
    }:
        return REGISTRATION_HOOK_TIMEOUT_SECONDS
    return 5


def _hook_group(
    executable: Path,
    provider: str,
    device: str,
    event: str,
    *,
    codex_native_queue: bool = False,
) -> dict[str, object]:
    timeout = _hook_timeout(provider, event)
    group: dict[str, object] = {
        "hooks": [
            {
                "type": "command",
                "command": _hook_command(
                    executable,
                    provider,
                    device,
                    event,
                    codex_native_queue=codex_native_queue,
                ),
                "timeout": timeout,
            }
        ]
    }
    if provider == "devin" and event == "PreToolUse":
        group["matcher"] = DEVIN_PRETOOL_MATCHER
    return group


def _native_helper_startup_hook_group(executable: Path, device: str) -> dict[str, object]:
    """Request one helper bootstrap on an ordinary Desktop prompt."""

    return {
        "hooks": [
            {
                "type": "command",
                "command": _hook_command(executable, "codex", device, "UserPromptSubmit"),
                "timeout": NATIVE_HOOK_TIMEOUT_SECONDS,
                "statusMessage": "Preparing Cross Agent Chat delivery",
            }
        ]
    }


def _merge_native_helper_hooks(config: dict[str, object], executable: Path, device: str) -> None:
    """Replace exactly CAC's three native hook definitions without touching peers."""

    hooks = config.get("hooks")
    if hooks is None:
        hook_map: dict[str, object] = {}
        config["hooks"] = hook_map
    elif isinstance(hooks, dict):
        hook_map = cast(dict[str, object], hooks)
    else:
        raise SettingsError("provider hooks must be an object")
    for event, owned in (
        ("UserPromptSubmit", [_native_helper_startup_hook_group(executable, device)]),
        (
            "PostToolUse",
            [
                native_helper_create_hook_group(),
                native_helper_dispatch_hook_group(),
                _hook_group(executable, "codex", device, "PostToolUse"),
            ],
        ),
    ):
        existing = hook_map.get(event, [])
        if not isinstance(existing, list):
            raise SettingsError(f"provider hook {event} must be a list")
        retained = [item for item in existing if not _owned_hook(item)]
        hook_map[event] = [*retained, *owned]


def _merge_hook(config: dict[str, object], event: str, owned: dict[str, object]) -> None:
    hooks = config.get("hooks")
    if hooks is None:
        hook_map: dict[str, object] = {}
        config["hooks"] = hook_map
    elif isinstance(hooks, dict):
        hook_map = cast(dict[str, object], hooks)
    else:
        raise SettingsError("provider hooks must be an object")
    existing = hook_map.get(event, [])
    if not isinstance(existing, list):
        raise SettingsError(f"provider hook {event} must be a list")
    owned_indices = [index for index, item in enumerate(existing) if _owned_hook(item)]
    unguarded_indices = [
        index for index in owned_indices if not _devin_env_guarded(existing[index])
    ]
    if len(unguarded_indices) > 1:
        raise SettingsError(f"provider hook {event} ownership is ambiguous")
    merged: list[object] = []
    replaced = False
    for item in existing:
        if not _owned_hook(item):
            merged.append(item)
        elif not replaced:
            merged.append(owned)
            replaced = True
    if not replaced:
        merged.append(owned)
    hook_map[event] = merged


def _remove_hooks(config: dict[str, object]) -> None:
    hooks = config.get("hooks")
    if not isinstance(hooks, dict):
        return
    hook_map = cast(dict[str, object], hooks)
    for event in list(hook_map):
        values = hook_map[event]
        if not isinstance(values, list):
            continue
        retained = [item for item in values if not _owned_hook(item)]
        if retained:
            hook_map[event] = retained
        else:
            del hook_map[event]
    if not hook_map:
        del config["hooks"]


def _merge_devin_hook(config: dict[str, object], event: str, owned: dict[str, object]) -> None:
    """Merge one owned hook in Devin's documented top-level event schema."""

    existing = config.get(event, [])
    if not isinstance(existing, list):
        raise SettingsError(f"Devin hook {event} must be a list")
    owned_indices = [index for index, item in enumerate(existing) if _owned_hook(item)]
    if len(owned_indices) > 1:
        raise SettingsError(f"Devin hook {event} ownership is ambiguous")
    merged: list[object] = []
    replaced = False
    for item in existing:
        if not _owned_hook(item):
            merged.append(item)
        elif not replaced:
            merged.append(owned)
            replaced = True
    if not replaced:
        merged.append(owned)
    config[event] = merged


def _remove_devin_hooks(config: dict[str, object]) -> None:
    for event in (
        "PreToolUse",
        "PostToolUse",
        "PermissionRequest",
        "UserPromptSubmit",
        "Stop",
        "PostCompaction",
        "SessionStart",
        "SessionEnd",
    ):
        values = config.get(event)
        if not isinstance(values, list):
            continue
        retained = [item for item in values if not _owned_hook(item)]
        if retained:
            config[event] = retained
        else:
            config.pop(event, None)


def _agy_hook_group(executable: Path, device: str) -> dict[str, object]:
    group: dict[str, object] = {}
    for event, operation in AGY_HOOK_OPERATIONS.items():
        command = shlex.join([str(executable), "_agy-" + operation, "--device", device])
        handlers = [{"type": "command", "command": command + ' --pid "$PPID"'}]
        group[event] = [{"matcher": "*", "hooks": handlers}] if event == "PostToolUse" else handlers
    return group


def _is_owned_agy_hook_group(group: object) -> bool:
    """True when every handler runs some cross-agent-chat `_agy-*` command."""
    if not isinstance(group, dict) or set(group) != set(AGY_HOOK_OPERATIONS):
        return False
    for event, entries in group.items():
        if event == "PostToolUse":
            if not (isinstance(entries, list) and len(entries) == 1):
                return False
            entries = entries[0].get("hooks") if isinstance(entries[0], dict) else None
        if not isinstance(entries, list) or not entries:
            return False
        for handler in entries:
            command = handler.get("command") if isinstance(handler, dict) else None
            try:
                argv = shlex.split(command) if isinstance(command, str) else []
            except ValueError:
                return False
            if (
                len(argv) < 2
                or Path(argv[0]).name != SERVER_NAME
                or not argv[1].startswith("_agy-")
            ):
                return False
    return True


def _remove_server(value: dict[str, object]) -> None:
    servers = value.get("mcpServers")
    if isinstance(servers, dict):
        servers.pop(SERVER_NAME, None)


def _mcp_route(executable: Path, provider: str, device: str) -> dict[str, object]:
    return {
        **(
            {"tools": {tool: {"eager": True} for tool in OWNED_MCP_TOOLS}}
            if provider == "agy"
            else {"type": "stdio"}
        ),
        "command": str(executable),
        "args": ["_mcp", "--provider", provider, "--device", device],
        "env": {},
    }


def _hook_event_name(event: str) -> str:
    name = {
        "SessionStart": "session_start",
        "SessionEnd": "session_end",
        "Stop": "stop",
    }.get(event)
    if name is None:
        raise SettingsError("unsupported Codex hook event")
    return name


def _hook_trust_hash(command: str, event: str, timeout: int) -> str:
    identity = {
        "event_name": _hook_event_name(event),
        "hooks": [
            {
                "type": "command",
                "command": command,
                "timeout": timeout,
                "async": False,
            }
        ],
    }
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _enable_hooks_feature(text: str) -> str:
    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError("Codex config.toml is invalid") from error
    features = document.get("features")
    if not isinstance(features, MutableMapping):
        features = tomlkit.table()
        document["features"] = features
    features["hooks"] = True
    return tomlkit.dumps(document)


def _restore_hooks_feature(text: str, snapshot: dict[str, object]) -> str:
    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError("Codex config.toml is invalid") from error
    features = document.get("features")
    if not isinstance(features, MutableMapping) or features.get("hooks") is not True:
        return tomlkit.dumps(document)
    if cast(bool, snapshot["present"]):
        features["hooks"] = snapshot["value"]
    else:
        features.pop("hooks", None)
        if not features:
            document.pop("features", None)
    return tomlkit.dumps(document)


def _toml_string(value: str) -> str:
    short_escapes = {
        "\b": "\\b",
        "\t": "\\t",
        "\n": "\\n",
        "\f": "\\f",
        "\r": "\\r",
        '"': '\\"',
        "\\": "\\\\",
    }
    encoded: list[str] = []
    for character in value:
        codepoint = ord(character)
        if 0xD800 <= codepoint <= 0xDFFF:
            raise SettingsError("Codex config.toml contains an invalid Unicode value")
        if character in short_escapes:
            encoded.append(short_escapes[character])
        elif codepoint < 0x20 or codepoint == 0x7F:
            encoded.append(f"\\u{codepoint:04X}")
        else:
            encoded.append(character)
    return '"' + "".join(encoded) + '"'


def _remove_owned_codex_tool_approval_overrides(text: str) -> str:
    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError("Codex config.toml is invalid") from error
    preserved_tools: MutableMapping[str, object] | None = None
    servers = document.get("mcp_servers")
    if isinstance(servers, MutableMapping):
        server = servers.pop(SERVER_NAME, None)
        if isinstance(server, MutableMapping):
            tools = server.get("tools")
            if isinstance(tools, MutableMapping):
                preserved_tools = copy.deepcopy(tools)
                for name in OWNED_MCP_TOOLS:
                    tool = preserved_tools.get(name)
                    if isinstance(tool, MutableMapping):
                        tool.pop("approval_mode", None)
    elif servers is not None:
        raise SettingsError("Codex mcp_servers must be a table")
    cleaned = tomlkit.dumps(document).rstrip()
    if preserved_tools:
        preserved_document = tomlkit.document()
        preserved_servers = tomlkit.table()
        preserved_server = tomlkit.table()
        preserved_tool_table = tomlkit.table()
        for name, value in preserved_tools.items():
            preserved_tool_table.add(name, copy.deepcopy(value))
        preserved_server.add("tools", preserved_tool_table)
        preserved_servers.add(SERVER_NAME, preserved_server)
        preserved_document.add("mcp_servers", preserved_servers)
        preserved = tomlkit.dumps(preserved_document).rstrip()
        cleaned = f"{cleaned}\n\n{preserved}" if cleaned else preserved
    return cleaned + ("\n" if cleaned else "")


def _strip_owned_toml_block(text: str) -> str:
    lines = text.splitlines(keepends=True)
    while True:
        removed = False
        ends = [index for index, line in enumerate(lines) if line.strip() == OWNED_TOML_END]
        for end in reversed(ends):
            starts = [index for index in range(end) if lines[index].strip() == OWNED_TOML_START]
            if not starts:
                continue
            start = starts[-1]
            try:
                tomlkit.parse("".join(lines[:start]))
                owned = tomlkit.parse("".join(lines[start + 1 : end]))
            except TOMLKitError:
                continue
            if set(owned).difference({"mcp_servers", "hooks"}):
                continue
            servers = owned.get("mcp_servers")
            if isinstance(servers, MutableMapping) and set(servers).difference({SERVER_NAME}):
                continue
            candidate = lines[:start] + lines[end + 1 :]
            try:
                tomlkit.parse("".join(candidate))
            except TOMLKitError:
                continue
            lines = candidate
            removed = True
            break
        if not removed:
            return "".join(lines)


def _codex_owned_toml(
    executable: Path,
    device: str,
    *,
    codex_native_queue: bool = False,
) -> str:
    command = _toml_string(str(executable))
    args = (
        "["
        + ", ".join(
            _toml_string(item) for item in ("_mcp", "--provider", "codex", "--device", device)
        )
        + "]"
    )
    text = (
        f'{OWNED_TOML_START}\n[mcp_servers."{SERVER_NAME}"]\ncommand = {command}\n'
        f"args = {args}\ntool_timeout_sec = {int(MCP_TOOL_TIMEOUT_SECONDS)}\n"
        'default_tools_approval_mode = "approve"\n'
    )
    return text + f"{OWNED_TOML_END}\n"


def _owned_hook_trust_keys(config: dict[str, object], hooks_path: Path) -> set[str]:
    raw_hooks = config.get("hooks")
    if not isinstance(raw_hooks, dict):
        return set()
    hook_map = cast(dict[str, object], raw_hooks)
    keys: set[str] = set()
    for event in ("SessionStart", "SessionEnd", "Stop"):
        groups = hook_map.get(event)
        if not isinstance(groups, list):
            continue
        for index, item in enumerate(groups):
            if _owned_hook(item):
                keys.add(f"{hooks_path}:{_hook_event_name(event)}:{index}:0")
    return keys


def _remove_owned_hook_trust(text: str, owned_keys: set[str]) -> str:
    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError("Codex config.toml is invalid") from error
    hooks = document.get("hooks")
    if isinstance(hooks, MutableMapping):
        state = hooks.get("state")
        if isinstance(state, MutableMapping):
            for key in owned_keys:
                state.pop(key, None)
    return tomlkit.dumps(document)


def _retain_matching_owned_command_hook_trust(
    text: str,
    config: dict[str, object],
    hooks_path: Path,
    executable: Path,
    device: str,
    *,
    codex_native_queue: bool,
) -> str:
    """Keep provider-written command trust only when the exact hook still matches."""

    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError("Codex config.toml is invalid") from error
    hooks = document.get("hooks")
    state = hooks.get("state") if isinstance(hooks, MutableMapping) else None
    raw_hooks = config.get("hooks")
    if not isinstance(state, MutableMapping) or not isinstance(raw_hooks, dict):
        return tomlkit.dumps(document)
    hook_map = cast(dict[str, object], raw_hooks)
    for event in ("SessionStart", "SessionEnd", "Stop"):
        groups = hook_map.get(event)
        if not isinstance(groups, list):
            continue
        command = _hook_command(
            executable, "codex", device, event, codex_native_queue=codex_native_queue
        )
        expected = _hook_trust_hash(command, event, _hook_timeout("codex", event))
        for index, group in enumerate(groups):
            if not _owned_hook(group):
                continue
            key = f"{hooks_path}:{_hook_event_name(event)}:{index}:0"
            value = state.get(key)
            if not isinstance(value, MutableMapping) or value.get("trusted_hash") != expected:
                state.pop(key, None)
    return tomlkit.dumps(document)


def _toml_servers(text: str, owner: str) -> tuple[tomlkit.TOMLDocument, MutableMapping[str, Any]]:
    try:
        document = tomlkit.parse(text)
    except TOMLKitError as error:
        raise SettingsError(f"{owner} config.toml is invalid") from error
    servers = document.get("mcp_servers")
    if servers is None:
        return document, {}
    if not isinstance(servers, MutableMapping):
        raise SettingsError(f"{owner} mcp_servers must be a table")
    return document, servers


def _remove_owned_codex_server(text: str) -> str:
    document, servers = _toml_servers(text, "Codex")
    servers.pop(SERVER_NAME, None)
    return tomlkit.dumps(document)


def _grok_config(text: str, server: dict[str, object] | None) -> str:
    """Grok's config.toml with this server set, or removed when ``server`` is None."""
    document, servers = _toml_servers(text, "Grok")
    current = servers.get(SERVER_NAME)
    if server is None:
        if _runs_this_server(current):
            del servers[SERVER_NAME]
        if "mcp_servers" in document and not servers:
            del document["mcp_servers"]
        rest = tomlkit.dumps(document).rstrip("\n")  # drop the blank line that set it apart
        return rest + "\n" if rest else ""
    disabled = document.get("disabled_mcp_servers")
    if SERVER_NAME not in servers and isinstance(disabled, list) and SERVER_NAME in disabled:
        # Grok also reads Claude's entry of this name, which cannot work here and may have
        # been turned off. Connecting Grok turns its own on; a later choice is kept.
        disabled.remove(SERVER_NAME)
    if "mcp_servers" not in document:
        document["mcp_servers"] = tomlkit.table(is_super_table=True)
    if isinstance(current, MutableMapping):
        current.update(server)  # other settings on the entry are the user's
    else:
        entry = tomlkit.table()
        entry.update(server)
        cast(MutableMapping[str, Any], document["mcp_servers"])[SERVER_NAME] = entry
    return tomlkit.dumps(document)


def _runs_this_server(entry: object) -> bool:
    command = entry.get("command") if isinstance(entry, MutableMapping) else None
    return isinstance(command, str) and Path(command).name == SERVER_NAME
