"""Grok CLI hooks."""

from __future__ import annotations

import json
import os
import re
import shutil
from pathlib import Path

from cross_agent_chat import (
    iterm2_bridge,
    wake,
)
from cross_agent_chat.codex import hook_context
from cross_agent_chat.core import ChatError, Inbox, Registry, Route, canonical_cwd, valid_uuid

# Grok reads no text back from SessionStart or UserPromptSubmit, so messages go in after a
# tool call or at the end of a turn.
HOOK_OPERATIONS = {
    "SessionStart": "register",
    "UserPromptSubmit": "register",
    "PostToolUse": "drain",
    "Stop": "stop",
    "SessionEnd": "end",
}


def home() -> Path:
    return Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser().resolve()


def binary() -> Path:
    found = shutil.which("grok")
    candidate = Path(found) if found is not None else home() / "bin" / "grok"
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise ChatError("installed Grok CLI is unavailable")
    return candidate.resolve(strict=True)


def is_grok(executable: Path) -> bool:
    """Whether this is a Grok CLI: ``grok``, or a versioned file such as ``grok-1.0.116-macos``.

    Updates add a file beside the running one, and a Mac can hold more than one install.
    """
    return re.fullmatch(r"grok(-\d.*)?", executable.name) is not None


def _route(root: Path, session_id: str, owner: int) -> Route | None:
    return next(
        (
            route
            for route in Registry(root).routes()
            if route.provider == "grok" and route.session_id == session_id and route.pid == owner
        ),
        None,
    )


def hook(operation: str, device: str, pid: int, state_root_value: str | None) -> None:
    from cross_agent_chat.hook_io import _hook_json_record
    from cross_agent_chat.ownership import _route_current, nearest_owner
    from cross_agent_chat.registration import end_route, register_route
    from cross_agent_chat.wire import presence_is_enabled, state_root

    if not presence_is_enabled():
        return
    owner = nearest_owner(pid, is_grok)
    if owner is None:
        return
    try:
        raw = json.loads(_hook_json_record())
    except ValueError as error:
        raise ChatError("Grok hook input is invalid") from error
    event = raw.get("hook_event_name") if isinstance(raw, dict) else None
    if not isinstance(event, str) or HOOK_OPERATIONS.get(event) != operation:
        raise ChatError("Grok hook event is invalid")
    session_id = raw.get("sessionId")
    if not isinstance(session_id, str):
        raise ChatError("Grok hook has no session id")
    valid_uuid(session_id, "Grok session id")
    root = state_root(state_root_value)
    if operation == "register":
        cwd = raw.get("workspaceRoot") or raw.get("cwd")
        if not isinstance(cwd, str):
            raise ChatError("Grok workspace is invalid")
        # Never aliased: a version that predates Grok stops reading its registry when an
        # alias names a provider it does not know, and open sessions keep their version.
        route = register_route("grok", device, owner, root, session_id, canonical_cwd(cwd), None)
        iterm2_bridge.register_pane(root, route)
        wake.set_parked(root, route, False)
        return
    # Tool hooks also fire inside subagents, whose session ids were never registered.
    known = _route(root, session_id, owner)
    if known is None or not _route_current(root, known):
        return
    if operation == "end":
        end_route(root, known)
        return
    if event == "Stop" and raw.get("reason") != "end_turn":
        return  # also fires while the session shuts down, when nothing can be read

    def emit(rows: list[dict[str, str]]) -> None:
        text = hook_context(rows)
        reply: dict[str, object] = (
            {"decision": "block", "reason": text}
            if event == "Stop"
            else {"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}
        )
        print(json.dumps(reply), flush=True)

    # Idle first: a message that arrives after the drain below then finds it so.
    if event == "Stop":
        wake.set_parked(root, known, True)
    if Inbox(root, known).drain(emit) and event == "Stop":
        wake.set_parked(root, known, False)
