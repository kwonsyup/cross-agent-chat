"""Provider hook input and the inbox text a hook hands back."""

from __future__ import annotations

import json
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Final, cast

from cross_agent_chat import devin, grok, ownership
from cross_agent_chat.codex import CodexConsumerKind, hook_context
from cross_agent_chat.core import ChatError, Inbox, Route, canonical_cwd, stored_cwd, valid_uuid

MAX_HOOK_INPUT_BYTES: Final = 32 * 1024 * 1024


def _hook_json_record() -> str:
    """Read one JSON object from stdin without waiting for EOF.

    Native app-server hooks can keep the pipe open until the hook exits, so a
    complete object ends the read. Payloads carry whole prompts and tool output,
    so the bound is generous; reading in chunks keeps large inputs fast.
    """
    binary = getattr(sys.stdin, "buffer", None)
    data = b""
    while True:
        chunk = binary.read1(1 << 16) if binary is not None else sys.stdin.read(1 << 16).encode()
        if not chunk:
            break
        data += chunk
        if len(data) > MAX_HOOK_INPUT_BYTES:
            raise ChatError("hook input exceeds the bounded limit")
        start = data.lstrip()[:1]
        if start and start != b"{":
            raise ChatError("hook input is not a JSON object")
        if data.rstrip().endswith(b"}"):
            try:
                json.loads(data)
            except ValueError:
                continue  # an inner object closed; keep reading
            break
    return data.decode("utf-8", "replace")


class ForeignHookInput(ChatError):
    """A well-formed lifecycle envelope arrived without the fields its owning
    harness always sends: another harness imported and invoked this hook."""


def _foreign_hook_envelope(raw: dict[object, object]) -> bool:
    """Whether the envelope lacks every field the owning harness always sends.

    Claude Code always sends ``cwd`` and ``transcript_path``; an envelope missing both
    came from another harness importing this hook (Devin's ``read_config_from``).
    """
    return "cwd" not in raw and "transcript_path" not in raw


def hook_input(expected_event: str) -> dict[str, object]:
    text = _hook_json_record()
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as error:
        raise ChatError("hook input is not JSON") from error
    if not isinstance(raw, dict) or raw.get("hook_event_name") != expected_event:
        raise ChatError("hook event is invalid")
    session_id = raw.get("session_id", raw.get("sessionId"))
    cwd = raw.get("cwd")
    if not isinstance(session_id, str) or not isinstance(cwd, str):
        if _foreign_hook_envelope(raw):
            raise ForeignHookInput("hook lacks session identity or cwd")
        raise ChatError("hook lacks session identity or cwd")
    raw["session_id"] = valid_uuid(session_id, "session id")
    raw["_cwd_unavailable"] = False
    if expected_event != "SessionEnd":
        raw["cwd"] = canonical_cwd(cwd)
        return cast(dict[str, object], raw)
    try:
        raw["cwd"] = canonical_cwd(cwd)
    except ChatError as error:
        if not isinstance(error.__cause__, FileNotFoundError):
            raise error
        raw["cwd"] = stored_cwd(cwd)
        raw["_cwd_unavailable"] = True
    return cast(dict[str, object], raw)


def _borrowed_claude_hook(pid: int) -> bool:
    """Whether another tool ran this Claude hook: Devin and Grok read Claude's settings.

    Registering it would list that tool as a Claude session that never answers. The invoker's
    executable, not an inherited environment variable, identifies the harness, so a
    Claude session nested under either still registers as itself.
    """
    binary = ownership._hook_invoker_binary(pid)
    if binary is None:
        return False
    if binary.name == "devin" or grok.is_grok(binary):
        return True
    try:
        return binary in devin.devin_binaries()
    except ChatError:
        return False


def _codex_child(raw: dict[str, object]) -> bool:
    source = raw.get("source")
    return source == "subagent" or (
        isinstance(source, dict) and bool({"subagent", "subAgent", "sub_agent"} & source.keys())
    )


def emit_inbox_hook(
    root: Path, route: Route, event: str, base: dict[str, object] | None = None
) -> bool:
    inbox = Inbox(root, route)
    if not inbox.path.exists():
        return False
    if (
        route.provider == "codex"
        and event == "SessionStart"
        and route.client is None
        and _process_consumer_kind(route.pid) != "interactive"
    ):
        return False

    def emit(messages: list[dict[str, str]]) -> None:
        context = hook_context(messages)
        existing = (base or {}).get("hookSpecificOutput")
        if isinstance(existing, dict) and isinstance(existing.get("additionalContext"), str):
            context = existing["additionalContext"] + "\n\n" + context
        payload = (
            {"decision": "block", "reason": context}
            if event == "Stop"
            else {"hookSpecificOutput": {"hookEventName": event, "additionalContext": context}}
        )
        print(json.dumps(payload, ensure_ascii=False), flush=True)

    return inbox.drain(emit)


def _hook_consumer_kind(raw: dict[str, object]) -> CodexConsumerKind:
    """Use only provider-reported hook metadata as a Stop-time fallback."""
    originator = raw.get("originator")
    source = raw.get("source")
    if originator == "codex_exec" or source == "exec":
        return "exec"
    if originator == "codex-tui" or source in {"vscode", "native", "tui"}:
        return "interactive"
    return "unknown"


def _process_consumer_kind(pid: int) -> CodexConsumerKind:
    """Classify only the owning Codex process argv, never cwd or display text."""
    try:
        result = subprocess.run(
            ["/bin/ps", "-ww", "-p", str(pid), "-o", "command="],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=1.0,
            check=False,
        )
    except (AssertionError, OSError, subprocess.SubprocessError):
        return "unknown"
    if result.returncode != 0:
        return "unknown"
    try:
        argv = shlex.split(result.stdout.strip())
    except ValueError:
        return "unknown"
    codex_index = next(
        (index for index, token in enumerate(argv) if Path(token).name == "codex"), None
    )
    if codex_index is None:
        return "unknown"
    tail = argv[codex_index + 1 :]
    if tail and tail[0] == "exec":
        return "exec"
    if not tail:
        return "interactive"
    return "unknown"
