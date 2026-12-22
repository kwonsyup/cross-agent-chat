"""An open session's tool server moves to a newly installed version by itself."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SOURCE = Path(__file__).parents[1] / "src"


def _release(folder: Path, name: str, *, works: bool = True) -> Path:
    """One installed version. It notes each start, so a test can see who is serving."""
    script = folder / name / "cross-agent-chat"
    script.parent.mkdir()
    body = (
        f"open({str(folder / 'starts')!r}, 'a').write('{name} ' + str(os.getpid()) + chr(10))\n"
        "from cross_agent_chat.cli import main\nraise SystemExit(main())\n"
        if works
        else "raise SystemExit(1)\n"
    )
    script.write_text(
        f"#!{sys.executable}\nimport os, sys\nsys.path.insert(0, {str(SOURCE)!r})\n{body}"
    )
    script.chmod(0o755)
    return script


def _point(command: Path, release: Path) -> None:
    fresh = command.with_name("fresh")
    fresh.symlink_to(release)
    fresh.replace(command)


@pytest.mark.parametrize("works", [True, False])
def test_an_open_session_keeps_working_across_an_update(tmp_path: Path, works: bool) -> None:
    command = tmp_path / "command"
    _point(command, _release(tmp_path, "old"))
    server = subprocess.Popen(
        [
            *(str(command), "_mcp", "--provider", "claude", "--device", "studio"),
            *("--state-root", str(tmp_path / "state")),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env={**os.environ, "CROSS_AGENT_CHAT_PRESENCE": "off"},
    )
    assert server.stdin is not None and server.stdout is not None

    def line(identifier: int | None, method: str, **params: object) -> bytes:
        message: dict[str, object] = {"jsonrpc": "2.0", "method": method, "params": params}
        if identifier is not None:
            message["id"] = identifier
        return json.dumps(message).encode() + b"\n"

    def answer() -> dict[str, object]:
        assert server.stdout is not None
        return dict(json.loads(server.stdout.readline()))

    def send(data: bytes) -> None:
        assert server.stdin is not None
        server.stdin.write(data)
        server.stdin.flush()

    try:
        hello: dict[str, object] = {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "fixture", "version": "1"},
        }
        send(line(1, "initialize", **hello))
        assert answer()["id"] == 1
        send(line(None, "notifications/initialized") + line(2, "tools/list"))
        assert answer()["id"] == 2

        _point(command, _release(tmp_path, "new", works=works))
        # Two requests in one write, and the start of a third.
        third = line(5, "tools/list")
        send(line(3, "tools/list") + line(4, "tools/list") + third[:20])
        assert [answer()["id"], answer()["id"]] == [3, 4]
        send(third[20:])
        assert "result" in answer()
        # An id from before the update is still refused, so nothing runs twice.
        send(line(2, "tools/list"))
        assert "already used" in json.dumps(answer())
    finally:
        server.stdin.close()
        server.wait(timeout=20)
    assert server.returncode == 0
    serving = [row.split() for row in (tmp_path / "starts").read_text().splitlines()]
    last, pid = [row for row in serving if row[1] == str(server.pid)][-1]
    assert last == ("new" if works else "old") and int(pid) == server.pid
