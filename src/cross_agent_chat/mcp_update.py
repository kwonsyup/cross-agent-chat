"""Move an open session's tool server to a newly installed version.

A provider starts the server once and keeps it for as long as the session lives. When a
request finds a newer installation, the process replaces itself with it. Its pid, parent
and pipes stay the same, so the provider notices nothing and the sender keeps its identity.
"""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from contextlib import suppress
from pathlib import Path
from typing import IO

CONTINUE_OPTION = "--continue-fd"
_PROBE = {"jsonrpc": "2.0", "id": "update-check", "method": "ping"}


class Updater:
    """Notices when the command this server was started with leads to another release."""

    def __init__(self, command: str, arguments: list[str]) -> None:
        self.command = command
        self.arguments = arguments
        self.running = self._release()
        self.refused: Path | None = None

    def _release(self) -> Path | None:
        with suppress(OSError):
            return Path(self.command).resolve(strict=True)
        return None

    def _is_ours(self, release: Path) -> bool:
        """A sibling of the running release: <runtime>/releases/<id>/bin/<command>."""
        return (
            self.running is not None
            and release.parts[-5:-3] == (f"{release.name}-runtime", "releases")
            and release.parents[2] == self.running.parents[2]
            and release.name == self.running.name
            and release.stat().st_uid == os.getuid()
        )

    def _state(self, seen: Iterable[object], unread: bytes) -> IO[bytes]:
        state = tempfile.TemporaryFile()  # noqa: SIM115 - handed to the next process
        header = {"command": self.command, "seen": list(seen)}
        state.write(json.dumps(header).encode() + b"\n" + unread)
        state.seek(0)
        os.set_inheritable(state.fileno(), True)
        return state

    def _argv(self, release: Path, state: IO[bytes]) -> list[str]:
        return [str(release), *self.arguments, CONTINUE_OPTION, str(state.fileno())]

    def _takes_over(self, release: Path) -> bool:
        """Rehearse: the new version must pick up a session like this one and answer."""
        with self._state([], json.dumps(_PROBE).encode() + b"\n") as state:
            rehearsal = subprocess.run(
                self._argv(release, state),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                pass_fds=(state.fileno(),),
                timeout=10,
                check=False,
            )
        answer = {"jsonrpc": "2.0", "id": _PROBE["id"], "result": {}}
        return rehearsal.returncode == 0 and json.loads(rehearsal.stdout) == answer

    def hand_over(self, frame: bytes, source: object, seen: Iterable[object]) -> None:
        """Replace this process if a newer release is installed; otherwise just return."""
        release = self._release()
        if release is None or release in (self.running, self.refused):
            return
        # Whatever goes wrong from here, this version still answers the request itself.
        with suppress(OSError, ValueError, subprocess.SubprocessError):
            if (
                isinstance(source, io.BufferedReader)
                and self._is_ours(release)
                and self._takes_over(release)
            ):
                with self._state(seen, frame + _unread(source)) as state:
                    os.execv(release, self._argv(release, state))
        self.refused = release  # do not try again on every request


def _unread(source: io.BufferedReader) -> bytes:
    """Input already taken from the provider beyond the current request, left in place."""
    raw = source.raw
    descriptors = raw.descriptors if isinstance(raw, _Joined) else [source.fileno()]
    before = [os.get_blocking(descriptor) for descriptor in descriptors]
    for descriptor in descriptors:
        os.set_blocking(descriptor, False)
    try:
        unread = source.peek()
        if len(descriptors) > 1:  # an earlier hand-over is not read to its end yet
            position = os.lseek(descriptors[0], 0, os.SEEK_CUR)
            unread += os.pread(descriptors[0], os.fstat(descriptors[0]).st_size, position)
        return unread
    finally:
        for descriptor, blocking in zip(descriptors, before, strict=True):
            os.set_blocking(descriptor, blocking)


class _Joined(io.RawIOBase):
    """The handed-over bytes, then everything the provider sends from here on."""

    def __init__(self, descriptors: list[int]) -> None:
        self.descriptors = descriptors

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: memoryview) -> int | None:  # type: ignore[override]
        try:
            data = os.read(self.descriptors[0], len(buffer))
            if not data and len(self.descriptors) > 1:
                os.close(self.descriptors.pop(0))
                data = os.read(self.descriptors[0], len(buffer))
        except BlockingIOError:
            return None
        buffer[: len(data)] = data
        return len(data)


def take_over(descriptor: int) -> tuple[IO[bytes], str, set[object]]:
    """The earlier process's unanswered input, its command, and the request ids it used."""
    os.set_inheritable(descriptor, False)
    stream = io.BufferedReader(_Joined([descriptor, sys.stdin.fileno()]))
    header = json.loads(stream.readline())
    return stream, header["command"], set(header["seen"])
