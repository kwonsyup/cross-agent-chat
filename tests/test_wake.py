"""An idle session in a provider's shared service is woken without a terminal."""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from uuid import uuid4

import pytest

from cross_agent_chat import iterm2_bridge, ownership, wake
from cross_agent_chat.core import ChatError, Inbox, Provider, Registry, Route
from cross_agent_chat.iterm2_bridge import CUE

SOURCE = Path(__file__).parents[1] / "src"

# Stands in for `devin acp`: answers over the protocol, and takes the message when prompted.
SERVICE = """
import json, pathlib, sys
sys.path.insert(0, {source!r})
from cross_agent_chat.core import Inbox, Registry
root = pathlib.Path({root!r})
for line in sys.stdin:
    request = json.loads(line)
    with open({log!r}, "a") as log:
        log.write(json.dumps([sys.argv[1:], request["method"], request["params"]]) + "\\n")
    print(json.dumps({{"jsonrpc": "2.0", "id": request["id"], "method": "ask/client"}}), flush=True)
    if request["method"] == "session/prompt":
        for route in Registry(root).routes():
            Inbox(root, route).drain(lambda rows: None)
    else:
        print(json.dumps({{"jsonrpc": "2.0", "id": request["id"], "result": {{}}}}), flush=True)
"""


def _route(root: Path, provider: Provider = "devin") -> Route:
    route = Route.create(
        provider=provider, session_id=str(uuid4()), device="node", pid=os.getpid(), cwd=str(root)
    )
    Registry(root).upsert(route)
    return route


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """The state folder and the call log of a stand-in service, seen from a hostile project."""
    root, log, tools = tmp_path / "state", tmp_path / "log", tmp_path / "bin"
    root.mkdir(mode=0o700)
    tools.mkdir()
    service = SERVICE.format(source=str(SOURCE), root=str(root), log=str(log))
    (tools / "devin").write_text(f"#!{sys.executable}{service}")
    (tools / "devin").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tools}:{os.environ['PATH']}")
    monkeypatch.setenv("PYTHONPATH", str(SOURCE))
    monkeypatch.setattr(wake, "in_shared_service", lambda _route: True)
    project = tmp_path / "project"
    project.mkdir()
    for module in ("pty", "asyncio"):
        (project / f"{module}.py").write_text(f"open({str(tmp_path / 'ran')!r}, 'w')\n")
    monkeypatch.chdir(project)
    return root, log


def _until(done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 20
    while not done() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert done()


def test_an_idle_session_is_prompted_once_and_only_when_idle(
    tmp_path: Path, service: tuple[Path, Path]
) -> None:
    root, log = service
    route = _route(root)
    inbox = Inbox(root, route)

    wake.set_parked(root, route, True)
    assert not wake.wake_if_parked(root, route, native_wake=False)  # nothing to read
    inbox.put(str(uuid4()), "hello")
    wake.set_parked(root, route, False)
    assert not wake.wake_if_parked(root, route, native_wake=False)  # busy: its hook delivers
    wake.set_parked(root, route, True)
    assert wake.wake_if_parked(root, route, native_wake=False)
    assert not wake.wake_if_parked(root, route, native_wake=False)
    wake.set_parked(root, route, True)
    assert not inbox.peek() or not wake.wake_if_parked(root, route, native_wake=False)

    _until(lambda: not inbox.peek())
    assert not (tmp_path / "ran").exists()
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert [method for _argv, method, _params in calls] == [
        "initialize",
        "session/load",
        "session/prompt",
    ]
    assert calls[-1][2]["sessionId"] == route.session_id
    assert list((root / "idle").iterdir())
    Registry(root).remove(route.provider, route.session_id, route.pid, generation=route.generation)
    assert not list((root / "idle").iterdir())
    assert calls[-1][2]["prompt"] == [{"type": "text", "text": CUE}]


def test_a_wake_that_certainly_failed_is_tried_again_for_the_next_message(
    service: tuple[Path, Path],
) -> None:
    root, _log = service
    route = _route(root)
    (Path(os.environ["PATH"].split(":")[0]) / "devin").write_text("#!/bin/sh\nexit 1\n")
    Inbox(root, route).put(str(uuid4()), "first")
    wake.set_parked(root, route, True)
    assert wake.wake_if_parked(root, route, native_wake=False)
    _until(lambda: wake._state(root, route)["parked"] is True)
    assert not wake.wake_if_parked(root, route, native_wake=False)  # not in a loop
    Inbox(root, route).put(str(uuid4()), "second")
    assert wake.wake_if_parked(root, route, native_wake=False)
    _until(lambda: wake._state(root, route)["parked"] is True)


def test_a_turn_that_starts_meanwhile_cancels_the_wake(service: tuple[Path, Path]) -> None:
    root, log = service
    route = _route(root)
    tool = Path(os.environ["PATH"].split(":")[0]) / "devin"
    answering = tool.with_name("answering")
    tool.rename(answering)
    go = root.parent / "go"
    tool.write_text(f'#!/bin/sh\nwhile [ ! -e {go} ]; do sleep 0.05; done\nexec {answering} "$@"\n')
    tool.chmod(0o755)
    Inbox(root, route).put(str(uuid4()), "hello")
    wake.set_parked(root, route, True)
    assert wake.wake_if_parked(root, route, native_wake=False)
    wake.set_parked(root, route, False)  # the user's own prompt
    go.touch()
    _until(lambda: log.exists() and "session/load" in log.read_text())
    time.sleep(1)
    assert "session/prompt" not in log.read_text()
    assert wake._state(root, route)["parked"] is False


def test_the_iterm2_helper_never_imports_from_the_project(
    tmp_path: Path, service: tuple[Path, Path]
) -> None:
    root, _log = service
    assert not iterm2_bridge._call(root, _route(root), "wake", str(uuid4()))
    assert not (tmp_path / "ran").exists()


@pytest.mark.parametrize("provider", ["agy", "grok"])
def test_sessions_sharing_a_process_are_told_apart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: Provider
) -> None:
    first = _route(tmp_path, provider)
    monkeypatch.setattr(ownership, "nearest_owner", lambda *_args: os.getpid())
    monkeypatch.setattr(wake, "runs_in_shared_service", lambda _route: True)

    monkeypatch.delenv("GROK_SESSION_ID", raising=False)
    with pytest.raises(ChatError, match="sender is unavailable"):  # even with only one known
        ownership.authenticate_mcp_sender(tmp_path, provider, os.getpid(), None)
    second = _route(tmp_path, provider)

    def sender(session_id: str) -> Route:
        monkeypatch.setenv("GROK_SESSION_ID", session_id)
        named = session_id if provider == "agy" else None
        return ownership.authenticate_mcp_sender(tmp_path, provider, os.getpid(), named)

    assert sender(first.session_id).generation == first.generation
    assert sender(second.session_id).generation == second.generation
    with pytest.raises(ChatError, match="sender is unavailable"):
        sender(str(uuid4()))
