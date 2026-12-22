from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from cross_agent_chat import iterm2_bridge as bridge
from cross_agent_chat import ownership
from cross_agent_chat.core import CodexClient, Inbox, ProcessFacts, Registry, Route, atomic_bytes


def _route(root: Path) -> Route:
    route = Route.create(
        provider="codex", session_id=str(uuid4()), device="node", pid=os.getpid(), cwd=str(root)
    )
    Registry(root).upsert(route)
    return route


def _screen(lines: list[str], x: int = 2, y: int = 1) -> SimpleNamespace:
    return SimpleNamespace(
        cursor_coord=SimpleNamespace(x=x, y=200 + y),
        windowed_coord_range=SimpleNamespace(
            coordRange=SimpleNamespace(start=SimpleNamespace(y=200))
        ),
        number_of_lines=len(lines),
        line=lambda i: SimpleNamespace(string=lines[i]),
    )


def test_bridge_remains_inert_without_private_enabled_marker_and_pane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = _route(tmp_path)
    monkeypatch.setenv("ITERM_SESSION_ID", "w1t2p3:" + str(uuid4()))
    monkeypatch.setattr(bridge, "_call", lambda *_: pytest.fail("unexpected optional API call"))
    marker = tmp_path / bridge.MARKER
    monkeypatch.setattr(sys, "platform", "darwin")
    for content in (b"", b"0\n", b"1", b"1\nunsafe"):
        atomic_bytes(marker, content)
        bridge.register_pane(tmp_path, route)
        assert bridge.pane_identity(tmp_path, route) == {}
        assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    atomic_bytes(marker, b"1\n")
    marker.chmod(0o644)
    bridge.register_pane(tmp_path, route)
    marker.chmod(0o600)
    monkeypatch.setattr(sys, "platform", "linux")
    bridge.register_pane(tmp_path, route)
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.delenv("ITERM_SESSION_ID")
    bridge.register_pane(tmp_path, route)
    assert not (tmp_path / "iterm2").exists()


@pytest.mark.parametrize(
    ("provider", "lines", "x", "expected"),
    [
        ("agy", ["──────", "> ", "──────"], 2, True),
        (
            "agy",
            [
                "──────",
                "> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)",
                "──────",
            ],
            2,
            True,
        ),
        (
            "agy",
            [
                "──────",
                ">\x00Accept-edits mode: file edits auto-approved (shift+tab to cycle)",
                "──────",
            ],
            2,
            True,
        ),
        ("agy", ["──────", ">", "──────", "? for shortcuts\x00Accept-edits mode"], 2, True),
        ("agy", ["──────", "> \x00draft", "──────"], 2, False),
        ("agy", ["──────", "> draft", "──────"], 2, False),
        ("agy", ["──────", "> ", "another line of the draft", "──────"], 2, False),
        ("agy", ["output", "> ", "──────"], 2, False),
        ("agy", ["──────", "> ", "──────"], 0, False),
        ("codex", ["", "\u203a ", "? for shortcuts"], 2, True),
        ("codex", ["", "\u203a ", "part of a multiline draft"], 2, False),
        ("claude", ["──────", "\u276f ", "──────"], 2, True),
        ("devin", ["", "> ", "──────"], 2, True),
        ("devin", ["", "\u276d " + bridge.DEVIN_HINT, "──────"], 2, True),
        ("devin", ["", "\u276d Ask Devin to review my draft", "──────"], 2, False),
        ("devin", ["", "\u276d draft", "──────"], 2, False),
        ("devin", ["", "\u276d " + bridge.DEVIN_HINT, "──────"], 9, False),
        ("grok", ["  ╭────╮", "  │ \u276f    │", "  ╰── Grok 4.7 ─╯"], 6, True),
        ("grok", ["  ╭────╮", "  │ \u276f hi │", "  ╰── Grok 4.7 ─╯"], 6, False),
        ("grok", ["  ╭────╮", "  │ \u276f    │", "  │ draft  │"], 6, False),
        ("grok", ["  ╭────╮", "  │ \u276f    │", "  ╰── Grok 4.7 ─╯"], 0, False),
        ("shell", ["──────", "$ ", "──────"], 2, False),
    ],
)
def test_only_empty_provider_editor_at_cursor(
    provider: str, lines: list[str], x: int, expected: bool
) -> None:
    assert bridge._empty_prompt(provider, _screen(lines, x)) is expected


def test_wake_only_once_in_original_foreground_idle_pane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = _route(tmp_path)
    marker = tmp_path / bridge.MARKER
    atomic_bytes(marker, b"1\n")
    monkeypatch.setattr(sys, "platform", "darwin")
    identifier = "w0t0p1:" + str(uuid4())
    monkeypatch.setenv("ITERM_SESSION_ID", identifier)
    connection = SimpleNamespace(websocket=SimpleNamespace(close=AsyncMock()))
    variables = {"jobPid": str(route.pid), "name": "Editor", "tty": "/dev/ttys001"}
    active_transaction: list[bool] = []
    sent: list[str] = []

    @asynccontextmanager
    async def transaction(_connection: Any) -> Any:
        active_transaction.append(True)
        try:
            yield
        finally:
            active_transaction.pop()

    async def send(text: str, *, suppress_broadcast: bool) -> None:
        assert active_transaction and suppress_broadcast
        sent.append(text)

    session = SimpleNamespace(
        session_id=identifier.split(":")[1],
        async_get_variable=AsyncMock(side_effect=variables.__getitem__),
        async_get_screen_contents=AsyncMock(
            return_value=_screen(["", "\u203a ", "? for shortcuts"])
        ),
        async_send_text=send,
    )
    app = SimpleNamespace(get_session_by_id=Mock(return_value=session))
    api = SimpleNamespace(
        Connection=SimpleNamespace(async_create=AsyncMock(return_value=connection)),
        async_get_app=AsyncMock(return_value=app),
        Transaction=transaction,
    )
    monkeypatch.setitem(sys.modules, "iterm2", api)
    monkeypatch.setattr(bridge, "_foreground", lambda *_: True)

    def call(root: Path, owner: Route, op: str, ident: str) -> bool:
        return asyncio.run(bridge._run(op, root, owner.generation, ident))

    monkeypatch.setattr(bridge, "_call", call)
    bridge.register_pane(tmp_path, route)
    app.get_session_by_id.assert_called_once_with(session.session_id, include_buried=False)
    assert bridge.pane_identity(tmp_path, route) == {
        "iterm_session_id": identifier,
        "pane_title": "Editor",
    }
    bridge.register_pane(tmp_path, route)
    assert app.get_session_by_id.call_count == 1

    inbox = Inbox(tmp_path, route)
    bridge.set_parked(tmp_path, route, True)
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    inbox.put(str(uuid4()), "message that must stay in the inbox")
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=True)
    variables["jobPid"] = "invalid"
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    variables["jobPid"] = str(route.pid)
    session.session_id = str(uuid4())
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    session.session_id = identifier.split(":")[1]
    bridge.set_parked(tmp_path, route, False)
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    assert sent == []

    def became_active() -> SimpleNamespace:
        # A user prompt raced the sender after the first eligibility check.
        bridge.set_parked(tmp_path, route, False)
        return _screen(["", "\u203a ", "? for shortcuts"])

    bridge.set_parked(tmp_path, route, True)
    session.async_get_screen_contents.side_effect = became_active
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    assert sent == []
    session.async_get_screen_contents.side_effect = None
    bridge.set_parked(tmp_path, route, True)
    assert bridge.wake_if_parked(tmp_path, route, native_wake=False)
    bridge.set_parked(tmp_path, route, True)
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    assert sent == ["Check cross-agent-chat inbox\r"]
    assert len(inbox.peek()) == 1
    atomic_bytes(marker, b"0\n")
    atomic_bytes(marker, b"1\n")
    assert not bridge.pane_identity(tmp_path, route)
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    bridge.register_pane(tmp_path, route)
    bridge.set_parked(tmp_path, route, True)
    Registry(tmp_path).remove(
        route.provider, route.session_id, route.pid, generation=route.generation
    )
    assert not bridge.wake_if_parked(tmp_path, route, native_wake=False)
    bridge.forget_pane(tmp_path, route)
    assert not bridge.pane_identity(tmp_path, route)


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        ("12 12 ttys012", True),
        ("12 13 ttys012", False),
        ("12 12 ttys013", False),
        ("", False),
    ],
)
def test_foreground_process_group_matches_exact_tty(
    monkeypatch: pytest.MonkeyPatch, output: str, expected: bool
) -> None:
    monkeypatch.setattr(subprocess, "run", Mock(return_value=SimpleNamespace(stdout=output)))
    assert bridge._foreground(12, "/dev/ttys012") is expected


@pytest.mark.parametrize(
    ("bound_client", "job", "parent", "executable", "group", "foreground", "expected"),
    [
        (False, 21, 20, "/usr/bin/caffeinate", 10, True, True),
        (True, 21, 10, "/usr/bin/caffeinate", 10, True, True),
        (False, 21, 10, "/usr/bin/caffeinate", 10, True, False),
        (True, 21, 19, "/usr/bin/caffeinate", 10, True, False),
        (True, 21, 10, "/usr/bin/caffeinate", 18, True, False),
        (True, 21, 10, "/usr/bin/caffeinate", 10, False, False),
        (False, 21, 20, "/bin/sh", 10, True, False),
        (True, 21, 10, "/tmp/caffeinate", 10, True, False),
        (False, 20, 10, "/bin/example", 10, False, False),
        (True, 20, 10, "/bin/example", 10, True, True),
    ],
)
def test_only_the_provider_or_its_foreground_sleep_inhibitor_can_own_input(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bound_client: bool,
    job: int,
    parent: int,
    executable: str,
    group: int,
    foreground: bool,
    expected: bool,
) -> None:
    client = CodexClient(20, 1, 0, "/tmp/example/relay.sock", 10) if bound_client else None
    route = replace(
        _route(tmp_path), pid=11 if bound_client else 20, logical_alias="example", client=client
    )
    monkeypatch.setattr(bridge, "_foreground", lambda pid, tty: pid == 20 and foreground)
    monkeypatch.setattr(os, "getpgid", {20: 10, 21: group}.__getitem__)
    monkeypatch.setattr(ownership, "_hook_invoker_binary", lambda pid: Path(executable))
    monkeypatch.setattr(bridge, "process_facts", lambda pid: ProcessFacts(parent, 1, 0))
    assert bridge._foreground_job(route, str(job), "/dev/ttys012") is expected


@pytest.mark.parametrize(("window", "expected"), [("/bin/devin", True), ("/bin/zsh", False)])
def test_a_window_whose_engine_is_a_child_of_the_same_program(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, window: str, expected: bool
) -> None:
    route = replace(_route(tmp_path), pid=20)
    monkeypatch.setattr(bridge, "_foreground", lambda _pid, _tty: True)
    monkeypatch.setattr(os, "getpgid", lambda _pid: 10)
    monkeypatch.setattr(
        ownership,
        "_hook_invoker_binary",
        lambda pid: Path("/bin/devin") if pid == 20 else Path(window),
    )
    monkeypatch.setattr(bridge, "process_facts", lambda _pid: ProcessFacts(10, 1, 0))
    assert bridge._foreground_job(route, "10", "/dev/ttys012") is expected
