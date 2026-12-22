"""An open session's tool server moves to a newly installed version by itself."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

SOURCE = Path(__file__).parents[1] / "src"


OLD, NEW, NEWER = "old", "new", "newer"
RELEASES = "cross-agent-chat-runtime/releases"
SERVER = "from cross_agent_chat.cli import main\nraise SystemExit(main())"


def _release(folder: Path, name: str, *, body: str = SERVER, ours: bool = True) -> Path:
    """One installed version. It notes each start, so a test can see who is serving."""
    script = folder / (RELEASES if ours else "elsewhere/releases") / name / "bin/cross-agent-chat"
    script.parent.mkdir(parents=True)
    script.write_text(
        f"#!{sys.executable}\nimport os, sys\nsys.path.insert(0, {str(SOURCE)!r})\n"
        f"open({str(folder / 'starts')!r}, 'a').write('{name} ' + str(os.getpid()) + chr(10))\n"
        + body
    )
    script.chmod(0o755)
    return script


def _point(command: Path, release: Path) -> None:
    fresh = command.with_name("fresh")
    fresh.symlink_to(release)
    fresh.replace(command)


class _Client:
    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.command = folder / "command"
        _point(self.command, _release(folder, OLD))
        self.server = subprocess.Popen(
            [
                *(str(self.command), "_mcp", "--provider", "claude", "--device", "studio"),
                *("--state-root", str(folder / "state")),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env={**os.environ, "CROSS_AGENT_CHAT_PRESENCE": "off"},
        )
        hello: dict[str, object] = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "fixture", "version": "1"},
        }
        self.send(self.line(1, "initialize", **hello))
        assert self.answer()["id"] == 1
        self.send(self.line(None, "notifications/initialized") + self.line(2, "tools/list"))
        assert self.answer()["id"] == 2

    @staticmethod
    def line(identifier: int | None, method: str, **params: object) -> bytes:
        message: dict[str, object] = {"jsonrpc": "2.0", "method": method, "params": params}
        if identifier is not None:
            message["id"] = identifier
        return json.dumps(message).encode() + b"\n"

    def send(self, data: bytes) -> None:
        assert self.server.stdin is not None
        self.server.stdin.write(data)
        self.server.stdin.flush()

    def answer(self) -> dict[str, object]:
        assert self.server.stdout is not None
        return dict(json.loads(self.server.stdout.readline()))

    def bunched_requests(self, first: int) -> None:
        """Two requests in one write, and a third cut in half."""
        third = self.line(first + 2, "tools/list")
        self.send(self.line(first, "tools/list") + self.line(first + 1, "tools/list") + third[:20])
        assert [self.answer()["id"], self.answer()["id"]] == [first, first + 1]
        self.send(third[20:])
        assert "result" in self.answer()

    def serving(self) -> str:
        """The version this same process last started as."""
        rows = [row.split() for row in (self.folder / "starts").read_text().splitlines()]
        return [name for name, pid in rows if int(pid) == self.server.pid][-1]

    def close(self) -> None:
        assert self.server.stdin is not None
        self.server.stdin.close()
        assert self.server.wait(timeout=20) == 0


@pytest.fixture
def client(tmp_path: Path) -> Iterator[_Client]:
    session = _Client(tmp_path)
    try:
        yield session
        session.close()
    finally:
        session.server.kill()


def test_an_open_session_moves_through_several_updates(client: _Client) -> None:
    for name, first in ((NEW, 10), (NEWER, 20)):
        _point(client.command, _release(client.folder, name))
        client.bunched_requests(first)
        assert client.serving() == name
    _point(
        client.command,
        client.folder / RELEASES / NEW / "bin/cross-agent-chat",
    )
    client.bunched_requests(30)  # a rolled-back update
    assert client.serving() == NEW
    # Ids from before the updates are still refused, so nothing runs twice.
    client.send(client.line(2, "tools/list"))
    assert "already used" in json.dumps(client.answer())


@pytest.mark.parametrize("broken", ["raise SystemExit(1)", "print('null')"])
def test_a_version_that_cannot_start_is_left_alone(client: _Client, broken: str) -> None:
    _point(client.command, _release(client.folder, NEW, body=broken))
    client.bunched_requests(10)
    client.bunched_requests(20)
    assert client.serving() == OLD
    assert (client.folder / "starts").read_text().count(NEW) == 1  # rehearsed once


def test_only_this_installations_releases_are_ever_run(client: _Client) -> None:
    _point(client.command, _release(client.folder, NEW, ours=False))
    client.bunched_requests(10)
    client.command.unlink()
    client.bunched_requests(20)
    assert client.serving() == OLD
    assert NEW not in (client.folder / "starts").read_text()
