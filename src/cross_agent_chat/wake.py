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
import threading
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
    state_lock,
)
from cross_agent_chat.iterm2_bridge import CUE

# What each provider's shared service is started as.
_SERVICES = {"agy": ("server", "run"), "devin": ("daemon", "run"), "grok": ("agent", "leader")}
_TIMEOUT = 30.0
_MODULE = "cross_agent_chat.wake"  # the helper runs as __main__ and may start another


def runs_in_shared_service(route: Route) -> bool:
    """Raises when the process cannot be inspected."""
    from cross_agent_chat.ownership import _darwin_process_argv

    service = _SERVICES.get(route.provider)
    if service is None:
        return False
    argv = _darwin_process_argv(route.pid)
    return any(tuple(argv[i : i + 2]) == service for i in range(1, len(argv)))


def in_shared_service(route: Route) -> bool:
    with suppress(ChatError, OSError):
        return runs_in_shared_service(route)
    return False


def _state_path(root: Path, route: Route) -> Path:
    return root / "idle" / f"{route.generation}.json"


def _state(root: Path, route: Route) -> dict[str, object]:
    path = _state_path(root, route)
    with suppress(OSError, ValueError, ChatError):
        require_private_file(path)
        record = json.loads(path.read_bytes())
        if isinstance(record, dict):
            return record
    return {}


def set_parked(root: Path, route: Route, parked: bool) -> None:
    """Record whether the session just went idle; only an idle one is ever woken."""
    iterm2_bridge.set_parked(root, route, parked)
    # A session once seen in a service keeps its mark, so a wake can always be cancelled.
    if _state_path(root, route).exists() or in_shared_service(route):
        _mark(root, route, parked)


def _mark(root: Path, route: Route, parked: bool) -> None:
    """A hook's word on the session. It also cancels a wake that is still on its way."""
    with suppress(OSError, ChatError), state_lock(root, "routes"):
        state = _state(root, route)
        if state.get("parked") is parked and "claim" not in state:
            return
        if Registry(root).current(route):
            path = _state_path(root, route)
            path.parent.mkdir(mode=0o700, exist_ok=True)
            state.pop("claim", None)
            atomic_json(path, {**state, "parked": parked})


def _claimed(root: Path, route: Route, claim: str) -> bool:
    return _state(root, route).get("claim") == claim


def _abandoned(state: dict[str, object]) -> bool:
    """A claim far older than any helper runs: that helper was killed."""
    claimed_at = state.get("claimed_at")
    return (
        "claim" in state
        and isinstance(claimed_at, float)
        and not 0 <= time.time() - claimed_at < 4 * _TIMEOUT
    )


def _release(root: Path, route: Route, claim: str) -> None:
    """A turn that starts cancels the claim. While it stands none did: the session is idle."""
    with suppress(OSError, ChatError), state_lock(root, "routes"):
        state = _state(root, route)
        if state.pop("claim", None) == claim:
            atomic_json(_state_path(root, route), {**state, "parked": True})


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
        event_id = unread[-1]["event_id"]
        with state_lock(root, "routes"):
            state = _state(root, route)
            if (
                not (state.get("parked") is True or _abandoned(state))
                or state.get("wake_event") == event_id
                or not Registry(root).current(route)
            ):
                return False
            # Claimed before anything is sent: a prompt whose outcome is unknown is never
            # repeated. The message stays unread, so the next turn delivers it regardless.
            atomic_json(
                _state_path(root, route),
                {
                    **state,
                    "parked": False,
                    "wake_event": event_id,
                    "claim": event_id,
                    "claimed_at": time.time(),
                },
            )
        try:
            worker = subprocess.Popen(
                # -P: never import from the folder a session happens to work in.
                [sys.executable, "-P", "-m", _MODULE, str(root), route.generation, event_id],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError:
            _release(root, route, event_id)
            return False
        threading.Thread(target=worker.wait, daemon=True).start()
        return True
    return False


def _program(name: str, fallback: Path) -> str:
    return shutil.which(name) or str(fallback)


def _join(root: Path, route: Route, claim: str) -> None:
    """Prompt the open conversation as one more client, and leave once it took the message."""

    def taken() -> bool:
        return not Inbox(root, route).peek()

    def wanted() -> bool:
        return _claimed(root, route, claim)

    if not wanted():
        return
    if route.provider == "agy":
        program = _program("agy", Path.home() / ".local/bin/agy")
        _through_terminal(
            [program, "--server", "--conversation", route.session_id, "-i", CUE], route, wanted
        )
    elif route.provider == "devin":
        program = _program("devin", Path.home() / ".local/bin/devin")
        _through_acp([program, "acp", "--process-model=daemon"], route, wanted, taken)
    elif route.provider == "grok":
        from cross_agent_chat import grok

        _through_acp([str(grok.binary()), "agent", "--leader", "stdio"], route, wanted, taken)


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


def _through_acp(
    command: list[str], route: Route, wanted: Callable[[], bool], taken: Callable[[], bool]
) -> None:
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
        if not answered(2) or not wanted():  # a turn may have started meanwhile
            return
        request(3, "session/prompt", {**session, "prompt": [{"type": "text", "text": CUE}]})
        while time.monotonic() < deadline and not taken():
            if select.select([source], [], [], 0.2)[0] and not os.read(source.fileno(), 65536):
                return


def _through_terminal(command: list[str], route: Route, wanted: Callable[[], bool]) -> None:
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
            while time.monotonic() < deadline and process.poll() is None and wanted():
                if select.select([controller], [], [], 0.2)[0]:
                    os.read(controller, 65536)
            os.close(controller)  # output nobody reads would keep it from exiting
            controller = -1
    finally:
        for descriptor in (controller, terminal):
            if descriptor >= 0:
                os.close(descriptor)


def _run(root: Path, generation: str, claim: str) -> None:
    for route in Registry(root).routes():
        if route.generation != generation or route.provider not in _SERVICES:
            continue
        with suppress(OSError, ChatError):
            _join(root, route, claim)
        if _claimed(root, route, claim):
            _release(root, route, claim)
            # A message that came meanwhile gets its own try; this one does not repeat.
            wake_if_parked(root, route, native_wake=False)


if __name__ == "__main__":
    _run(Path(sys.argv[1]), *sys.argv[2:])
