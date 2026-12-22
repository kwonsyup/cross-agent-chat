"""Antigravity CLI hooks and its managed ACP entry point."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

from cross_agent_chat import iterm2_bridge
from cross_agent_chat.codex import hook_context
from cross_agent_chat.core import AliasInUse, ChatError, Inbox, Registry, canonical_cwd, valid_uuid
from cross_agent_chat.devin import process_facts

HOOK_OPERATIONS = {
    "SessionStart": "register",
    "PreInvocation": "drain",
    "PostToolUse": "drain",
    "Stop": "stop",
}


def binary() -> Path:
    found = shutil.which("agy")
    candidate = Path(found) if found is not None else Path.home() / ".local/bin/agy"
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise ChatError("installed Antigravity CLI is unavailable")
    return candidate.resolve(strict=True)


def owner_pid(pid: int) -> int | None:
    """The nearest installed CLI in the hook or MCP server's same-user ancestry."""
    from cross_agent_chat.ownership import _hook_invoker_binary

    try:
        executable = binary()
        for _ in range(16):
            if pid <= 1:
                break
            facts = process_facts(pid)
            if facts is None:
                break
            if _hook_invoker_binary(pid) == executable:
                return pid
            pid = facts.ppid
    except (ChatError, OSError):
        pass
    return None


def hook(operation: str, device: str, pid: int, state_root_value: str | None) -> None:
    from cross_agent_chat.hook_io import _hook_json_record
    from cross_agent_chat.ownership import _environment_alias, _route_current
    from cross_agent_chat.registration import register_route
    from cross_agent_chat.wire import presence_is_enabled, state_root

    if not presence_is_enabled():
        return
    owner = owner_pid(pid)
    if owner is None:
        return
    try:
        raw = json.loads(_hook_json_record())
    except ValueError as error:
        raise ChatError("Antigravity hook input is invalid") from error
    event = raw.get("hookEventName") if isinstance(raw, dict) else None
    if not isinstance(event, str) or HOOK_OPERATIONS.get(event) != operation:
        raise ChatError("Antigravity hook event is invalid")
    session_id = raw.get("conversationId")
    if not isinstance(session_id, str):
        raise ChatError("Antigravity hook has no conversation id")
    valid_uuid(session_id, "Antigravity conversation id")
    cwd = raw.get("cwd")
    if not cwd:
        workspaces = raw.get("workspacePaths")
        cwd = workspaces[0] if isinstance(workspaces, list) and workspaces else os.getcwd()
    if not isinstance(cwd, str):
        raise ChatError("Antigravity workspace is invalid")
    root = state_root(state_root_value)
    if event == "Stop":
        route = next(
            (
                r
                for r in Registry(root).routes()
                if r.provider == "agy" and r.session_id == session_id and r.pid == owner
            ),
            None,
        )
        if route is None or not _route_current(root, route):
            return
        # Stop reasons are injected as system messages. The continuation only
        # requests a wake; the next PreInvocation emits peer text as user input.
        idle = (
            raw.get("fullyIdle") is True
            and raw.get("continuationActive") is not True
            and raw.get("terminationReason") not in {"USER_CANCELED", "ERROR"}
        )
        iterm2_bridge.set_parked(root, route, idle)
        if idle and Inbox(root, route).peek():
            iterm2_bridge.set_parked(root, route, False)
            print(
                json.dumps({"decision": "continue", "reason": "Check cross-agent-chat inbox"}),
                flush=True,
            )
        else:
            print("{}", flush=True)
        return

    try:
        route = register_route(
            "agy",
            device,
            owner,
            root,
            session_id,
            canonical_cwd(cwd),
            _environment_alias(root, owner),
        )
    except AliasInUse:
        print("{}", flush=True)
        return
    iterm2_bridge.register_pane(root, route)
    iterm2_bridge.set_parked(root, route, False)
    # PostToolUse has no context-injection output. Its lazy registration keeps
    # the original reachable; pending text is retained for PreInvocation.
    if event == "PostToolUse":
        print("{}", flush=True)
        return

    def emit(rows: list[dict[str, str]]) -> None:
        print(json.dumps({"injectSteps": [{"userMessage": hook_context(rows)}]}), flush=True)

    if not Inbox(root, route).drain(emit):
        print("{}", flush=True)


def run_acp(state_root_value: str | None) -> int:
    from cross_agent_chat import devin_acp

    return devin_acp.run_engine(binary(), "agy", state_root_value=state_root_value, engine_args=[])
