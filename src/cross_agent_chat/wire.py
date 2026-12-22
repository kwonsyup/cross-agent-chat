"""Local and tailnet sockets: paths, framing, timeouts and the shared retry pause."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import stat
import sys
import time
from pathlib import Path
from typing import Final, cast

from cross_agent_chat.core import SCHEMA_VERSION, ChatError, Route, ensure_private_dir
from cross_agent_chat.core import UnknownDeliveryError as UnknownDeliveryError
from cross_agent_chat.tailnet import TAILNET_PORT

MAX_FRAME_BYTES: Final = 64 * 1024


SOCKET_TIMEOUT_SECONDS: Final = 5.0


MCP_TOOL_TIMEOUT_SECONDS: Final = 270.0


PRE_EFFECT_RETRY_MAX_SECONDS: Final = 1.0


PRE_EFFECT_RETRY_ROOM_SECONDS: Final = 2.0


PRESENCE_ENV_VAR: Final = "CROSS_AGENT_CHAT_PRESENCE"


def state_root(value: str | None = None) -> Path:
    root = (
        Path(value).expanduser()
        if value is not None
        else Path.home() / ".local/state/cross-agent-chat"
    )
    if not root.is_absolute():
        raise ChatError("state root must be absolute")
    ensure_private_dir(root)
    return root


def presence_is_enabled() -> bool:
    value = os.environ.get(PRESENCE_ENV_VAR)
    if value in {None, ""}:
        return True
    if value == "off":
        return False
    raise ChatError(f"{PRESENCE_ENV_VAR} must be empty or 'off'")


SOCKET_DIR_ENV_VAR: Final = "CROSS_AGENT_CHAT_SOCKET_DIR"


def socket_path(root: Path, route: Route) -> Path:
    # Unix socket paths are short on macOS, so sockets live under /tmp, not the state root.
    directory = Path(os.environ.get(SOCKET_DIR_ENV_VAR) or f"/tmp/cross-agent-chat-{os.getuid()}")
    ensure_private_dir(directory)
    identity = f"{root.resolve()}:{route.provider}:{route.session_id}:{route.generation}"
    digest = hashlib.sha256(identity.encode()).hexdigest()
    return directory / f"{digest[:32]}.sock"


def courier_lock_path(root: Path, route: Route) -> Path:
    """Return the lifetime lock proving one courier owns a generation socket."""
    return socket_path(root, route).with_suffix(".lock")


def _is_owned_private_socket(metadata: os.stat_result) -> bool:
    """Apply the single ownership invariant for a generation socket path."""
    return (
        stat.S_ISSOCK(metadata.st_mode)
        and metadata.st_uid == os.getuid()
        and stat.S_IMODE(metadata.st_mode) == 0o600
    )


def require_socket(path: Path) -> None:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise ChatError("session courier is unavailable") from error
    if not _is_owned_private_socket(metadata):
        raise ChatError("session courier socket is unsafe")


def read_frame(
    connection: socket.socket,
    limit: int = MAX_FRAME_BYTES,
    *,
    deadline: float | None = None,
) -> bytes:
    # One absolute deadline bounds the whole frame (default: the socket timeout), so
    # a slow trickle cannot renew its budget on every recv.
    if deadline is None:
        configured = connection.gettimeout()
        if configured is not None:
            deadline = time.monotonic() + configured
    payload = b""
    while b"\n" not in payload:
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("courier frame deadline expired")
            connection.settimeout(remaining)
        chunk = connection.recv(min(65536, limit + 1 - len(payload)))
        if not chunk:
            break
        payload += chunk
        if len(payload) > limit:
            raise ChatError("courier frame exceeds the bounded limit")
    if not payload.endswith(b"\n") or payload.count(b"\n") != 1:
        raise ChatError("courier frame is malformed")
    return payload[:-1]


def emit_frame(connection: socket.socket, payload: dict[str, object]) -> None:
    frame = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n"
    connection.sendall(frame.encode())


def emit_frame_safely(connection: socket.socket, payload: dict[str, object]) -> None:
    try:
        emit_frame(connection, payload)
    except OSError:
        return


def request_socket(
    path: Path, payload: dict[str, object], *, timeout: float = SOCKET_TIMEOUT_SECONDS
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    attempted_write = False
    try:
        require_socket(path)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("courier exchange deadline expired before connect")
        client.settimeout(remaining)
        client.connect(str(path))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("courier exchange deadline expired before write")
        client.settimeout(remaining)
        attempted_write = True
        emit_frame(client, payload)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("courier exchange deadline expired before read")
        client.settimeout(remaining)
        raw = json.loads(read_frame(client, deadline=deadline))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ChatError) as error:
        if not attempted_write:
            raise ChatError("session courier is unavailable before delivery") from error
        raise UnknownDeliveryError("delivery state is unknown") from error
    finally:
        client.close()
    if not isinstance(raw, dict):
        raise UnknownDeliveryError("delivery state is unknown")
    return cast(dict[str, object], raw)


def request_tailnet(
    address: str,
    payload: dict[str, object],
    *,
    port: int = TAILNET_PORT,
    timeout: float = 2.0,
) -> dict[str, object]:
    """Exchange one bounded frame with a Tailnet broker."""
    deadline = time.monotonic() + timeout
    attempted_write = False
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Tailnet exchange deadline expired before connect")
        client = socket.create_connection((address, port), timeout=remaining)
        with client:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Tailnet exchange deadline expired before write")
            client.settimeout(remaining)
            attempted_write = True
            emit_frame(client, payload)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Tailnet exchange deadline expired before read")
            client.settimeout(remaining)
            raw: object = json.loads(read_frame(client, deadline=deadline))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ChatError) as error:
        if not attempted_write:
            raise ChatError("Tailnet peer is unavailable before delivery") from error
        raise UnknownDeliveryError("Tailnet delivery state is unknown") from error
    if not isinstance(raw, dict):
        raise UnknownDeliveryError("Tailnet delivery state is unknown")
    return cast(dict[str, object], raw)


def executable() -> Path:
    candidate = Path(sys.argv[0]).expanduser()
    try:
        return candidate.resolve(strict=True)
    except OSError as error:
        raise ChatError("runtime executable is unavailable") from error


def _bootstrap_response(response: dict[str, object], route: Route) -> bool:
    """Accept only the exact local listener bound to this route generation."""
    return response == {
        "schema_version": SCHEMA_VERSION,
        "status": "BOOTSTRAPPED",
        "generation": route.generation,
    }


def _remaining_operation_timeout(deadline: float, maximum: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ChatError("delivery timed out before provider acceptance")
    return min(maximum, remaining)


def _pre_effect_retry_pause(deadline: float, delay: float) -> float | None:
    """Pause before resending a provably pre-effect-refused frame.

    Returns the next backoff delay, or None when the deadline leaves no room for
    another attempt to start.
    """
    remaining = deadline - time.monotonic() - PRE_EFFECT_RETRY_ROOM_SECONDS
    if remaining <= 0:
        return None
    time.sleep(min(delay, remaining))
    return min(PRE_EFFECT_RETRY_MAX_SECONDS, delay * 2)
