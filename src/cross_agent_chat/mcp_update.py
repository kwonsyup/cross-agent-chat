"""Move an open session's tool server to a newly installed version.

A provider starts the server once and keeps it for as long as the session lives. When the
next request finds a newer installation, the process replaces itself with it. Its pid,
parent and pipes stay the same, so the provider notices nothing and the sender keeps its
identity.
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


class Updater:
    """Notices when the command this server was started with leads to another release."""

    def __init__(self, command: list[str]) -> None:
        self.command = command
        self.started = self._release()
        self.refused: Path | None = None

    def _release(self) -> Path | None:
        with suppress(OSError):
            return Path(self.command[0]).resolve(strict=True)
        return None

    def _can_continue(self, release: Path) -> bool:
        """The new version must start here and know how to take over."""
        try:
            probe = subprocess.run(
                [self.command[0], "_mcp", "--help"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        return probe.returncode == 0 and CONTINUE_OPTION in probe.stdout

    def hand_over(self, frame: bytes, source: object, seen: Iterable[object]) -> None:
        """Replace this process if a newer release is installed; otherwise just return."""
        release = self._release()
        if release is None or release in (self.started, self.refused):
            return
        if not isinstance(source, io.BufferedReader) or not self._can_continue(release):
            self.refused = release  # keep serving; do not probe again on every request
            return
        with tempfile.TemporaryFile() as pending:
            pending.write(json.dumps(list(seen)).encode() + b"\n" + frame + _buffered(source))
            pending.seek(0)
            os.set_inheritable(pending.fileno(), True)
            with suppress(OSError):  # still able to answer this request itself
                os.execv(self.command[0], [*self.command, CONTINUE_OPTION, str(pending.fileno())])
        self.refused = release


def _buffered(source: io.BufferedReader) -> bytes:
    """What was already read from the provider beyond the current request."""
    descriptor = source.fileno()
    os.set_blocking(descriptor, False)
    try:
        return source.peek()
    finally:
        os.set_blocking(descriptor, True)


class _Joined(io.RawIOBase):
    """The handed-over bytes, then everything the provider sends from here on."""

    def __init__(self, descriptors: list[int]) -> None:
        self.descriptors = descriptors

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: memoryview) -> int:  # type: ignore[override]
        while self.descriptors:
            data = os.read(self.descriptors[0], len(buffer))
            if data:
                buffer[: len(data)] = data
                return len(data)
            os.close(self.descriptors.pop(0))
        return 0


def take_over(descriptor: int) -> tuple[IO[bytes], set[object]]:
    """The previous process's unanswered input and the request ids it already used."""
    stream = io.BufferedReader(_Joined([descriptor, sys.stdin.fileno()]))
    return stream, set(json.loads(stream.readline()))
