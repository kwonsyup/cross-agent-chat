"""Wake an idle session that has unread messages.

Antigravity, Devin and Grok can run sessions in a shared background service. There, a second
client may join an open conversation and prompt it: no terminal is involved and a draft the
user is typing stays untouched. A session with a process of its own offers no such way in,
so it is woken through its iTerm2 pane when that is turned on.
"""

from __future__ import annotations

import fcntl
import json
import os
import pty
import select
import shutil
import signal
import struct
import subprocess
import sys
import termios
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

from cross_agent_chat import iterm2_bridge
from cross_agent_chat.core import (
    ChatError,
    Inbox,
    Registry,
    Route,
    atomic_json,
    require_private_file,
    session_key,
    state_lock,
)
from cross_agent_chat.iterm2_bridge import CUE

# What each provider's shared service is started as.
_SERVICES = {"agy": ("server", "run"), "devin": ("daemon", "run"), "grok": ("agent", "leader")}
_TIMEOUT = 30.0


def in_shared_service(route: Route) -> bool:
    from cross_agent_chat.ownership import _darwin_process_argv

    service = _SERVICES.get(route.provider)
    if service is None:
        return False
    with suppress(ChatError, OSError):
        argv = _darwin_process_argv(route.pid)
        return any(tuple(argv[i : i + 2]) == service for i in range(1, len(argv)))
    return False


def _state_path(root: Path, route: Route) -> Path:
    return root / "idle" / (session_key(route.provider, route.session_id) + ".json")


def _state(root: Path, route: Route) -> dict[str, object]:
    path = _state_path(root, route)
    with suppress(OSError, ValueError, ChatError):
        require_private_file(path)
        record = json.loads(path.read_bytes())
        if isinstance(record, dict) and record.get("generation") == route.generation:
            return record
    return {}


def set_parked(root: Path, route: Route, parked: bool) -> None:
    """Record whether the session just went idle; only an idle one is ever woken."""
    iterm2_bridge.set_parked(root, route, parked)
    if not in_shared_service(route):
        return
    with suppress(OSError, ChatError), state_lock(root, "routes"):
        state = _state(root, route)
        if state.get("parked") is not parked and Registry(root).current(route):
            path = _state_path(root, route)
            path.parent.mkdir(mode=0o700, exist_ok=True)
            atomic_json(path, {**state, "generation": route.generation, "parked": parked})


def forget(root: Path, route: Route) -> None:
    iterm2_bridge.forget_pane(root, route)
    with suppress(OSError):
        _state_path(root, route).unlink(missing_ok=True)


def wake_if_parked(root: Path, route: Route, *, native_wake: bool) -> bool:
    if native_wake:
        return False
    if not in_shared_service(route):
        return iterm2_bridge.wake_if_parked(root, route, native_wake=False)
    with suppress(OSError, ChatError):
        unread = Inbox(root, route).peek()  # takes the routes lock itself
        if not unread:
            return False
        event_id = unread[0]["event_id"]
        with state_lock(root, "routes"):
            state = _state(root, route)
            if (
                state.get("parked") is not True
                or state.get("wake_event") == event_id
                or not Registry(root).current(route)
            ):
                return False
            # Claimed before anything is sent: a prompt whose outcome is unknown is never
            # repeated. The message stays unread, so the next turn delivers it regardless.
            atomic_json(
                _state_path(root, route), {**state, "parked": False, "wake_event": event_id}
            )
        subprocess.Popen(
            [sys.executable, "-m", __name__, str(root), route.generation],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            cwd=route.cwd,
        )
        return True
    return False


def _program(name: str, fallback: Path) -> str:
    return shutil.which(name) or str(fallback)


def _join(root: Path, route: Route) -> None:
    """Prompt the open conversation as one more client, and leave once it took the message."""

    def taken() -> bool:
        return not Inbox(root, route).peek()

    if route.provider == "agy":
        program = _program("agy", Path.home() / ".local/bin/agy")
        _through_terminal(
            [program, "--server", "--conversation", route.session_id, "-i", CUE], route, taken
        )
    elif route.provider == "devin":
        program = _program("devin", Path.home() / ".local/bin/devin")
        _through_acp([program, "acp", "--process-model=daemon"], route, taken)
    elif route.provider == "grok":
        from cross_agent_chat import grok

        _through_acp([str(grok.binary()), "agent", "--leader", "stdio"], route, taken)


@contextmanager
def _ended(process: subprocess.Popen[bytes]) -> Iterator[None]:
    try:
        yield
    finally:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=3)


def _through_acp(command: list[str], route: Route, taken: Callable[[], bool]) -> None:
    """Load the conversation over the Agent Client Protocol and send one prompt."""
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    assert process.stdin is not None and process.stdout is not None
    sink, source = process.stdin, process.stdout
    os.set_blocking(source.fileno(), False)
    deadline = time.monotonic() + _TIMEOUT
    pending = b""

    def request(identifier: int, method: str, params: dict[str, object]) -> None:
        message = {"jsonrpc": "2.0", "id": identifier, "method": method, "params": params}
        sink.write(json.dumps(message).encode() + b"\n")
        sink.flush()

    def answered(identifier: int) -> bool:
        """Read until the reply to one request; everything else is for the other clients."""
        nonlocal pending
        while time.monotonic() < deadline:
            line, newline, rest = pending.partition(b"\n")
            if newline:
                pending = rest
                with suppress(ValueError):
                    reply = json.loads(line)
                    # The service sends requests of its own, which may reuse the number.
                    if reply.get("id") == identifier and "method" not in reply:
                        return "error" not in reply
                continue
            if select.select([source], [], [], 0.2)[0]:
                data = os.read(source.fileno(), 65536)
                if not data:
                    return False
                pending += data
        return False

    session: dict[str, object] = {"sessionId": route.session_id}
    with _ended(process):
        request(1, "initialize", {"protocolVersion": 1, "clientCapabilities": {}})
        if not answered(1):
            return
        request(2, "session/load", {**session, "cwd": route.cwd, "mcpServers": []})
        if not answered(2):
            return
        request(3, "session/prompt", {**session, "prompt": [{"type": "text", "text": CUE}]})
        while time.monotonic() < deadline and not taken():
            if select.select([source], [], [], 0.2)[0] and not os.read(source.fileno(), 65536):
                return


def _through_terminal(command: list[str], route: Route, taken: Callable[[], bool]) -> None:
    """Antigravity joins a conversation only from a terminal, so give it a hidden one."""
    controller, terminal = pty.openpty()
    try:
        fcntl.ioctl(terminal, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 120, 0, 0))
        process = subprocess.Popen(
            command,
            stdin=terminal,
            stdout=terminal,
            stderr=terminal,
            start_new_session=True,
            cwd=route.cwd,
            env={**os.environ, "TERM": "xterm-256color"},
        )
        os.close(terminal)
        terminal = -1
        deadline = time.monotonic() + _TIMEOUT
        with _ended(process):
            while time.monotonic() < deadline and process.poll() is None and not taken():
                if select.select([controller], [], [], 0.2)[0]:
                    os.read(controller, 65536)
            os.close(controller)  # output nobody reads would keep it from exiting
            controller = -1
    finally:
        for descriptor in (controller, terminal):
            if descriptor >= 0:
                os.close(descriptor)


if __name__ == "__main__":
    state_directory, generation = Path(sys.argv[1]), sys.argv[2]
    for candidate in Registry(state_directory).routes():
        if candidate.generation == generation and candidate.provider in _SERVICES:
            _join(state_directory, candidate)
