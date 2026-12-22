"""Optional, generation-bound iTerm2 pane discovery and parked-session wake."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import re
import subprocess
import sys
from contextlib import suppress
from pathlib import Path
from typing import Any

from cross_agent_chat.core import (
    ChatError,
    Inbox,
    Registry,
    Route,
    atomic_json,
    process_facts,
    require_private_file,
    session_key,
    state_lock,
    valid_name,
)

CUE = "Check cross-agent-chat inbox"
MARKER = "iterm2-bridge.enabled"
DEVIN_HINT = "Ask Devin to build features, fix bugs, or work on your code"
_SESSION = re.compile(
    r"(?:w\d+t\d+p\d+:)?([a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12})", re.IGNORECASE
)


def _enabled(root: Path) -> str | None:
    if sys.platform == "darwin":
        with suppress(OSError, ChatError):
            marker = root / MARKER
            require_private_file(marker)
            with marker.open("rb") as handle:
                if handle.read(3) == b"1\n":
                    info = os.fstat(handle.fileno())
                    return f"{info.st_ino}:{info.st_mtime_ns}"
    return None


def _pane_path(root: Path, route: Route) -> Path:
    key = route.logical_alias or session_key(route.provider, route.session_id)
    return root / "iterm2" / (key + ".json")


def _pane(root: Path, route: Route) -> dict[str, Any]:
    path = _pane_path(root, route)
    with suppress(OSError, ValueError, ChatError):
        require_private_file(path)
        record = json.loads(path.read_bytes())
        if (
            isinstance(record, dict)
            and record.get("generation") == route.generation
            and record.get("enabled_at")
            and record["enabled_at"] == _enabled(root)
        ):
            return record
    return {}


def _call(root: Path, route: Route, operation: str, identifier: str) -> bool:
    # API authentication may invoke AppleScript synchronously. Isolate its timeout
    # and diagnostics from the provider's hook stdout and from delivery receipts.
    with suppress(OSError, subprocess.TimeoutExpired):
        return (
            subprocess.run(
                [
                    sys.executable,
                    "-P",  # never import from the folder the session works in
                    "-m",
                    __name__,
                    operation,
                    str(root),
                    route.generation,
                    identifier,
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3,
                check=False,
            ).returncode
            == 0
        )
    return False


def register_pane(root: Path, route: Route) -> None:
    identifier = os.environ.get("ITERM_SESSION_ID", "")
    if not _SESSION.fullmatch(identifier) or not _enabled(root):
        return
    if _pane(root, route).get("iterm_session_id") != identifier:
        _call(root, route, "register", identifier)


def pane_identity(root: Path, route: Route) -> dict[str, str]:
    if not _enabled(root):
        return {}
    record = _pane(root, route)
    return {
        k: record[k] for k in ("iterm_session_id", "pane_title") if isinstance(record.get(k), str)
    }


def set_parked(root: Path, route: Route, parked: bool) -> None:
    if not _enabled(root) or not _pane_path(root, route).exists():
        return
    with suppress(OSError, ChatError), state_lock(root, "routes"):
        pane = _pane(root, route)
        if pane and pane.get("parked") is not parked and Registry(root).current(route):
            atomic_json(_pane_path(root, route), {**pane, "parked": parked})


def forget_pane(root: Path, route: Route) -> None:
    if _pane_path(root, route).exists():
        with suppress(OSError, ChatError), state_lock(root, "routes"):
            if _pane(root, route):
                _pane_path(root, route).unlink(missing_ok=True)


def wake_if_parked(root: Path, route: Route, *, native_wake: bool) -> bool:
    if native_wake or not _enabled(root):
        return False
    pane = _pane(root, route)
    identifier = pane.get("iterm_session_id")
    if pane.get("parked") is not True or not isinstance(identifier, str):
        return False
    with suppress(OSError, ChatError):
        unread = Inbox(root, route).peek()
        if unread and unread[0]["event_id"] != pane.get("wake_event"):
            return _call(root, route, "wake", identifier)
    return False


def _empty_prompt(provider: str, screen: Any) -> bool:
    # iTerm2 reports absolute cursor coordinates, including lost scrollback.
    y = screen.cursor_coord.y - screen.windowed_coord_range.coordRange.start.y
    if not 0 <= y < screen.number_of_lines:
        return False
    line = screen.line(y).string
    if provider == "agy":
        # iTerm2 represents an unoccupied terminal cell with NUL. Keep its column.
        line = line.replace("\x00", " ")
    if provider == "grok":
        return _empty_boxed_prompt(line, screen, y)
    glyphs = {"agy": ">", "claude": "❯", "codex": "›", "devin": "❭❯>"}.get(provider, "")  # noqa: RUF001
    stripped = line.lstrip(" ")
    if not stripped or stripped[0] not in glyphs:
        return False
    start = len(line) - len(stripped) + 2
    if screen.cursor_coord.x != start:
        return False
    tail = stripped[1:].replace("\x00", " ").strip()
    if provider == "devin" and tail == DEVIN_HINT:
        tail = ""  # shown only while the editor is empty, behind a cursor at its start
    if provider == "agy":
        if y == 0 or y + 1 >= screen.number_of_lines:
            return False
        # Require the input box, not an identically prefixed line in model output.
        for i in (y - 1, y + 1):
            if re.fullmatch(r"─{5,}", screen.line(i).string.strip(" \x00")) is None:
                return False
        return tail in {
            "",
            "Auto mode: edits & safe commands auto-approved (shift+tab to cycle)",
            "Accept-edits mode: file edits auto-approved (shift+tab to cycle)",
        }
    if tail or y + 1 >= screen.number_of_lines:
        return False
    # A multi-line draft can have its cursor on an empty first line. Only
    # accept a complete editor whose bottom border or shortcut footer follows.
    for i in range(y + 1, min(y + 4, screen.number_of_lines)):
        footer = screen.line(i).string.strip()
        if footer:
            return re.fullmatch(r"─{5,}", footer) is not None or footer.startswith(
                "? for shortcuts"
            )
    return False


def _empty_boxed_prompt(line: str, screen: Any, y: int) -> bool:
    """Grok's editor: one row holding only the prompt sign, right above the box's bottom."""
    row = line.replace("\x00", " ")
    match = re.fullmatch(r"( *│ ❯ ) *│ *", row)  # noqa: RUF001
    if match is None or screen.cursor_coord.x != len(match[1]) or y + 1 >= screen.number_of_lines:
        return False
    below = str(screen.line(y + 1).string).replace("\x00", " ").strip()
    return below.startswith("╰─") and below.endswith("╯")


def _foreground(pid: int, tty: object) -> bool:
    if not isinstance(tty, str) or re.fullmatch(r"/dev/ttys[0-9]+", tty) is None:
        return False
    # The API's foreground-job display may lag while a subprocess takes the
    # terminal. Ask the kernel-backed process table which group owns this TTY.
    fields = subprocess.run(
        ["/bin/ps", "-p", str(pid), "-o", "pgid=,tpgid=,tty="],
        capture_output=True,
        text=True,
        timeout=0.25,
        check=False,
    ).stdout.split()
    return (
        len(fields) == 3
        and fields[0].isdecimal()
        and int(fields[0]) > 0
        and fields[0] == fields[1]
        and fields[2] == Path(tty).name
    )


def _foreground_job(route: Route, job: object, tty: object) -> bool:
    from cross_agent_chat.ownership import _hook_invoker_binary

    pid = route.client.pid if route.client is not None else route.pid
    if not _foreground(pid, tty):
        return False
    if str(job) == str(pid):
        return True
    # iTerm2 can report the system sleep inhibitor instead of the TUI. It is
    # input-transparent only in the provider's own foreground job.
    if re.fullmatch(r"[1-9][0-9]{0,8}", str(job)) is None:
        return False
    helper_pid = int(str(job))
    with suppress(OSError):
        if os.getpgid(helper_pid) != os.getpgid(pid):
            return False
        own = process_facts(pid)
        if own is not None and own.ppid == helper_pid:
            # Devin's window runs the session's engine as a child of the same program.
            return _hook_invoker_binary(helper_pid) == _hook_invoker_binary(pid)
        if _hook_invoker_binary(helper_pid) != Path("/usr/bin/caffeinate"):
            return False
        facts = process_facts(helper_pid)
        return facts is not None and (
            facts.ppid == pid
            or (route.client is not None and facts.ppid == route.client.launcher_pid)
        )
    return False


async def _visit(api: Any, connection: Any, root: Path, route: Route, op: str, ident: str) -> bool:
    from cross_agent_chat.ownership import _route_current

    match = _SESSION.fullmatch(ident)
    if not match or not _enabled(root):
        return False
    app = await api.async_get_app(connection)
    session = app.get_session_by_id(match[1], include_buried=False)
    if session is None or session.session_id.casefold() != match[1].casefold():
        return False
    async with api.Transaction(connection):
        # Only the process of this exact generation may own input. A shell
        # prompt, a child command, an SSH client, and another pane all fail closed.
        job = await session.async_get_variable("jobPid")
        tty = await session.async_get_variable("tty")
        if op == "register":
            title = await session.async_get_variable("name")
            if not isinstance(title, str) or not title:
                return False
            with state_lock(root, "routes"):
                epoch = _enabled(root)
                if (
                    not epoch
                    or not _route_current(root, route)
                    or not _foreground_job(route, job, tty)
                ):
                    return False
                existing = _pane(root, route)
                if existing and existing.get("iterm_session_id") != ident:
                    return False
                atomic_json(
                    _pane_path(root, route),
                    {
                        "parked": False,
                        **existing,
                        "generation": route.generation,
                        "enabled_at": epoch,
                        "iterm_session_id": ident,
                        "pane_title": valid_name(title[:128], "pane title"),
                    },
                )
                return True
        if op != "wake":
            return False
        if not _empty_prompt(route.provider, await session.async_get_screen_contents()):
            return False
        inbox = Inbox(root, route)
        # Inbox writers use atomic replace and the routes lock. A changed inode
        # between peek and claiming the cue invalidates this snapshot.
        snapshot = inbox.path.stat()
        messages = inbox.peek()
        with state_lock(root, "routes"):
            pane = _pane(root, route)
            if (
                not messages
                or not os.path.samestat(snapshot, inbox.path.stat())
                or not _enabled(root)
                or not _route_current(root, route)
                or pane.get("iterm_session_id") != ident
                or pane.get("parked") is not True
                or messages[0]["event_id"] == pane.get("wake_event")
                or not _foreground_job(route, job, tty)
            ):
                return False
            # Claim before the first possible input byte. A lost API reply must
            # never replay a keystroke. The message stays unread for its hook.
            atomic_json(
                _pane_path(root, route),
                {**pane, "parked": False, "wake_event": messages[0]["event_id"]},
            )
            # Devin takes text and Return arriving together for a paste and does not submit it.
            together = route.provider != "devin"
            await session.async_send_text(CUE + "\r" * together, suppress_broadcast=True)
    if not together:
        await asyncio.sleep(0.3)
        async with api.Transaction(connection):
            screen = await session.async_get_screen_contents()
            y = screen.cursor_coord.y - screen.windowed_coord_range.coordRange.start.y
            typed = screen.line(y).string.replace("\x00", " ").strip()
            job = await session.async_get_variable("jobPid")
            tty = await session.async_get_variable("tty")
            if typed[1:] != " " + CUE or not _foreground_job(route, job, tty):
                return False  # someone is typing; the message waits for their next prompt
            await session.async_send_text("\r", suppress_broadcast=True)
    return True


async def _run(op: str, root: Path, generation: str, ident: str) -> bool:
    if op not in {"register", "wake"} or not _enabled(root) or not _SESSION.fullmatch(ident):
        return False
    routes = [r for r in Registry(root).routes() if r.generation == generation]
    if len(routes) != 1:
        return False
    route = routes[0]
    if op == "register" and ident != os.environ.get("ITERM_SESSION_ID"):
        return False
    if op == "wake" and _pane(root, route).get("iterm_session_id") != ident:
        return False
    api = importlib.import_module("iterm2")
    connection = await api.Connection.async_create()
    try:
        return await _visit(api, connection, root, route, op, ident)
    finally:
        await connection.websocket.close()


if __name__ == "__main__":
    op, directory, generation, ident = sys.argv[1:]
    raise SystemExit(0 if asyncio.run(_run(op, Path(directory), generation, ident)) else 1)
