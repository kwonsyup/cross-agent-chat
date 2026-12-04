"""Exact original input through an already running, owning Codex CLI daemon.

No daemon is started, thread resumed, permission changed, or failed effect retried.
The private owner socket is checked for queue/add and steer support before use.
Idle input targets the original queue and active input targets the exact turn.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import stat
import struct
import subprocess as subprocess
import time
from pathlib import Path
from typing import Final, cast

from cross_agent_chat import __version__
from cross_agent_chat.core import (
    ChatError,
    CodexClient,
    Registry,
    Route,
    UnknownDeliveryError,
    bounded_message,
    canonical_cwd,
    state_lock,
    valid_uuid,
)

PROBE_SECONDS: Final = 2.0
ACCEPT_SECONDS: Final = 10.0
MAX_RESPONSE_BYTES: Final = 256 * 1024
LOCAL_PEERPID: Final = 2  # Darwin sys/un.h, SOL_LOCAL = 0


class DaemonMethodUnavailable(ChatError):
    """The authenticated owner rejected an unknown method before any effect."""


def _profile_socket(profile: str) -> Path:
    return Path(profile) / "app-server-control" / "app-server-control.sock"


def _connect_owner(sock: socket.socket, endpoint: Path) -> int:
    resolved = endpoint.resolve(strict=True)
    info, parent = resolved.stat(), resolved.parent.stat()
    if (
        not stat.S_ISSOCK(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o077
        or parent.st_uid != os.geteuid()
        or parent.st_mode & 0o077
    ):
        raise ChatError("Codex owning daemon socket is unsafe")
    sock.connect(str(resolved))
    peer = struct.unpack("i", sock.getsockopt(0, LOCAL_PEERPID, 4))[0]
    if peer <= 0:
        raise ChatError("Codex daemon owner is unavailable")
    return int(peer)


def is_profile_daemon(profile: str, pid: int) -> bool:
    """A shared daemon's environment cannot identify a particular terminal."""
    endpoint = _profile_socket(profile)
    if not endpoint.exists():
        return False
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(PROBE_SECONDS)
        return _connect_owner(sock, endpoint) == pid


class _Client:
    """One bounded RFC6455 connection authenticated to the route's owner PID."""

    def __init__(
        self, endpoint: Path, profile: str, timeout: float, pid: int | None = None
    ) -> None:
        self.deadline = time.monotonic() + timeout
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.buffer = b""
        self.identifier = 0
        self.effect_attempted = False
        self.launch_binding: tuple[Path, Route] | None = None
        try:
            self.socket.settimeout(self.remaining())
            self.peer_pid = _connect_owner(self.socket, endpoint)
            if pid is not None and self.peer_pid != pid:
                raise ChatError("Codex daemon does not own this original")
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            request = (
                "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                f"Sec-WebSocket-Key: {key}\r\n\r\n"
            )
            self._send(request.encode("ascii"))
            while b"\r\n\r\n" not in self.buffer:
                self._receive()
                if len(self.buffer) > 8192:
                    raise ChatError("Codex daemon handshake is invalid")
            header, self.buffer = self.buffer.split(b"\r\n\r\n", 1)
            lines = header.decode("ascii").split("\r\n")
            fields = {
                name.lower(): value
                for name, value in (line.split(":", 1) for line in lines[1:] if ":" in line)
            }
            expected = base64.b64encode(
                hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
            ).decode("ascii")
            if (
                not lines[0].startswith("HTTP/1.1 101 ")
                or fields.get("sec-websocket-accept", "").strip() != expected
            ):
                raise ChatError("Codex daemon handshake is invalid")
            initialized = self.call(
                "initialize",
                {
                    "clientInfo": {"name": "cross-agent-chat", "version": __version__},
                    "capabilities": {"experimentalApi": True},
                },
            )
            if (
                not isinstance(initialized.get("codexHome"), str)
                or Path(str(initialized["codexHome"])).resolve() != Path(profile).resolve()
            ):
                raise ChatError("Codex daemon profile changed")
            self._frame({"method": "initialized"})
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        self.socket.close()

    def remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Codex daemon deadline expired")
        return remaining

    def _send(self, data: bytes) -> None:
        self.socket.settimeout(self.remaining())
        self.socket.sendall(data)

    def _receive(self) -> None:
        self.socket.settimeout(self.remaining())
        chunk = self.socket.recv(65536)
        if not chunk:
            raise EOFError("Codex daemon disconnected")
        self.buffer += chunk
        if len(self.buffer) > MAX_RESPONSE_BYTES:
            raise ChatError("Codex daemon response exceeds the bounded limit")

    def _exact(self, size: int) -> bytes:
        while len(self.buffer) < size:
            self._receive()
        value, self.buffer = self.buffer[:size], self.buffer[size:]
        return value

    def _write_frame(self, data: bytes, opcode: int = 1) -> None:
        mask = os.urandom(4)
        size = len(data)
        if size < 126:
            header = bytes([0x80 | opcode, 0x80 | size])
        elif size <= 65535:
            header = bytes([0x80 | opcode, 0x80 | 126]) + struct.pack("!H", size)
        else:
            header = bytes([0x80 | opcode, 0x80 | 127]) + struct.pack("!Q", size)
        self._send(
            header + mask + bytes(value ^ mask[index % 4] for index, value in enumerate(data))
        )

    def _frame(self, payload: dict[str, object]) -> None:
        self._write_frame(json.dumps(payload, separators=(",", ":")).encode("utf-8"))

    def _read_message(self) -> object:
        message = bytearray()
        started = False
        while True:
            flags, size_byte = self._exact(2)
            opcode, final = flags & 15, bool(flags & 0x80)
            if flags & 0x70 or size_byte & 0x80:
                raise ChatError("Codex daemon frame is invalid")
            size = size_byte & 0x7F
            if size == 126:
                size = struct.unpack("!H", self._exact(2))[0]
            elif size == 127:
                size = struct.unpack("!Q", self._exact(8))[0]
            if size > MAX_RESPONSE_BYTES or len(message) + size > MAX_RESPONSE_BYTES:
                raise ChatError("Codex daemon response exceeds the bounded limit")
            body = self._exact(size)
            if opcode == 8:
                raise EOFError("Codex daemon disconnected")
            if opcode in {9, 10}:
                if not final or size > 125:
                    raise ChatError("Codex daemon frame is invalid")
                if opcode == 9:
                    self._write_frame(body, 10)
                continue
            if (opcode == 1 and started) or opcode not in {0, 1} or (opcode == 0 and not started):
                raise ChatError("Codex daemon frame is invalid")
            started = True
            message.extend(body)
            if final:
                return json.loads(message.decode("utf-8"))

    def call(
        self, method: str, params: dict[str, object], *, effect: bool = False, probe: bool = False
    ) -> dict[str, object]:
        self.identifier += 1
        identifier = self.identifier
        # Set before the first byte: a partial write is also an uncertain effect.
        request = {"id": identifier, "method": method, "params": params}
        if effect and self.launch_binding is not None:
            root, route = self.launch_binding
            # Serialize only the effect write against rebinding. No registry
            # lock is held while the provider executes or responds.
            with state_lock(root, "routes"):
                if not route.process_is_live() or not Registry(root).current(route):
                    raise ChatError("Codex client changed before input")
                self.effect_attempted = True
                self._frame(request)
        else:
            self.effect_attempted |= effect
            self._frame(request)
        while True:
            value = self._read_message()
            if not isinstance(value, dict):
                raise ChatError("Codex daemon response is invalid")
            if isinstance(value.get("id"), bool):
                raise ChatError("Codex daemon response is invalid")
            if value.get("id") != identifier:
                # Notifications are never recorded or interpreted as receipts.
                continue
            if "result" in value and "error" in value:
                raise ChatError("Codex daemon response is contradictory")
            error = value.get("error")
            if isinstance(error, dict):
                code, message = error.get("code"), error.get("message")
                if probe and (
                    code == -32602
                    or (code == -32600 and message == "Invalid request: missing field `threadId`")
                ):
                    # Empty params identify a recognized method without naming
                    # a thread, selecting a turn, or submitting any input.
                    return {}
                if code == -32601 or (
                    code == -32600
                    and isinstance(message, str)
                    and message.startswith(f"Invalid request: unknown variant `{method}`")
                ):
                    self.effect_attempted = False
                    raise DaemonMethodUnavailable("Codex daemon input method is unavailable")
                if not effect or code in {-32600, -32602}:
                    self.effect_attempted = False
                    raise ChatError("Codex daemon rejected input before acceptance")
                raise UnknownDeliveryError("Codex owning daemon delivery is unknown")
            result = value.get("result")
            if probe or "error" in value or not isinstance(result, dict):
                raise ChatError("Codex daemon response is invalid")
            return cast(dict[str, object], result)

    def thread(self, thread_id: str, launch_client: CodexClient | None = None) -> dict[str, object]:
        result = self.call("thread/read", {"threadId": thread_id, "includeTurns": False})
        thread = result.get("thread")
        if (
            not isinstance(thread, dict)
            or thread.get("id") != thread_id
            or not isinstance(thread.get("cwd"), str)
            or thread.get("canAcceptDirectInput") is not True
            or (launch_client is None and thread.get("originator") != "codex-tui")
            or not isinstance(thread.get("status"), dict)
            or thread["status"].get("type") not in {"idle", "active"}
        ):
            raise ChatError("Codex daemon original input is unavailable")
        if launch_client is not None and (
            # On an already running daemon, originator can name its first
            # observer. Bind the TUI through its live launch selection and
            # require an original interactive thread on every input attempt.
            not launch_client.current(thread_id)
            or not isinstance(thread.get("originator"), str)
            or "parentThreadId" not in thread
            or thread["parentThreadId"] is not None
            or thread.get("attachedToThreadId") is not None
            or thread.get("source") not in ("cli", "vscode")
        ):
            raise ChatError("Codex launch did not select an original TUI thread")
        return cast(dict[str, object], thread)


def read_launch_thread(profile: str, thread_id: str, launch_client: CodexClient) -> tuple[int, str]:
    """Read a root TUI thread and the kernel PID serving this profile."""
    client = _Client(_profile_socket(profile), profile, PROBE_SECONDS)
    try:
        thread = client.thread(thread_id, launch_client)
        return client.peer_pid, canonical_cwd(cast(str, thread["cwd"]))
    finally:
        client.close()


class CodexDaemonIngress:
    """An exact route already owned by the qualified provider daemon."""

    def __init__(self, endpoint: Path, route: Route) -> None:
        self.endpoint, self.route = endpoint, route
        self.available = True

    def _thread(self, client: _Client) -> dict[str, object]:
        thread = client.thread(self.route.session_id, self.route.client)
        if thread["cwd"] != self.route.cwd:
            raise ChatError("Codex daemon original cwd changed")
        return thread

    def check(self) -> None:
        client = _Client(self.endpoint, str(self.route.profile_root), PROBE_SECONDS, self.route.pid)
        try:
            self._thread(client)
            try:
                for method in ("thread/queue/add", "turn/steer"):
                    client.call(method, {}, probe=True)
            except (ChatError, OSError, EOFError, ValueError):
                self.available = False
        finally:
            client.close()

    def accept(self, event_id: str, message: str, *, root: Path | None = None) -> dict[str, object]:
        identifier, body = valid_uuid(event_id, "event id"), bounded_message(message)
        client: _Client | None = None
        try:
            client = _Client(
                self.endpoint, str(self.route.profile_root), ACCEPT_SECONDS, self.route.pid
            )
            if self.route.client is not None:
                if root is None:
                    raise ChatError("Codex launch binding is unavailable")
                client.launch_binding = (root, self.route)
            thread = self._thread(client)
            inputs = [{"type": "text", "text": body, "text_elements": []}]
            params: dict[str, object] = {
                "threadId": self.route.session_id,
                "clientUserMessageId": identifier,
                "input": inputs,
            }
            status = cast(dict[str, object], thread["status"])
            if status["type"] == "active":
                turns = client.call(
                    "thread/turns/list",
                    {"threadId": self.route.session_id, "limit": 1, "itemsView": "notLoaded"},
                ).get("data")
                if (
                    not isinstance(turns, list)
                    or len(turns) != 1
                    or not isinstance(turns[0], dict)
                    or turns[0].get("status") != "inProgress"
                    or not isinstance(turns[0].get("id"), str)
                ):
                    raise ChatError("Codex daemon active turn changed before input")
                expected = valid_uuid(turns[0]["id"], "active turn id")
                params["expectedTurnId"] = expected
                result = client.call("turn/steer", params, effect=True)
                if result.get("turnId") != expected:
                    raise UnknownDeliveryError("Codex owning daemon delivery is unknown")
            else:
                result = client.call("thread/queue/add", params, effect=True)
                queued = result.get("queuedSubmission")
                if (
                    not isinstance(queued, dict)
                    or queued.get("clientUserMessageId") != identifier
                    or queued.get("input") != inputs
                    or not isinstance(queued.get("id"), str)
                ):
                    raise UnknownDeliveryError("Codex owning daemon delivery is unknown")
                valid_uuid(queued["id"], "queued submission id")
            return {
                "schema_version": 1,
                "event_id": identifier,
                "status": "TRANSPORT_ACCEPTED",
                "to": self.route.logical_alias or self.route.alias,
                "provider": "codex",
            }
        except DaemonMethodUnavailable:
            self.available = False
            raise
        except (OSError, EOFError, ValueError, ChatError) as error:
            if isinstance(error, UnknownDeliveryError) or (client and client.effect_attempted):
                raise UnknownDeliveryError(
                    "Codex owning daemon delivery is unknown; do not retry"
                ) from error
            if isinstance(error, ChatError):
                raise
            raise ChatError("Codex owning daemon is unavailable before input") from error
        finally:
            if client is not None:
                client.close()


def discover_daemon_ingress(
    binary: Path, environment: dict[str, str], route: Route
) -> CodexDaemonIngress | None:
    """Qualify only a running owner; missing/opted-out/unsupported routes stay Stop-bound."""
    if route.profile_root is None or route.provider != "codex":
        return None
    try:
        status = subprocess.run(
            [str(binary), "app-server", "daemon", "version"],
            env=environment,
            capture_output=True,
            text=True,
            timeout=PROBE_SECONDS,
            check=False,
        )
        if status.returncode != 0 or len(status.stdout) > 8192:
            return None
        report = json.loads(status.stdout)
        if (
            not isinstance(report, dict)
            or report.get("status") != "running"
            or not isinstance(report.get("socketPath"), str)
        ):
            return None
        endpoint = Path(report["socketPath"])
        expected = Path(route.profile_root) / "app-server-control" / "app-server-control.sock"
        if endpoint != expected:
            return None
        ingress = CodexDaemonIngress(endpoint, route)
        ingress.check()
        return ingress
    except (OSError, EOFError, ValueError, ChatError, subprocess.SubprocessError):
        return None
