"""Local broker reachable by Tailnet nodes permitted by the user's ACL policy."""

from __future__ import annotations

import errno
import json
import os
import re
import select
import socket
import sys
import threading
import time
from concurrent.futures import Executor, Future, ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from cross_agent_chat import __version__
from cross_agent_chat.core import SCHEMA_VERSION, ChatError
from cross_agent_chat.receiving import authorize_remote, receive_remote
from cross_agent_chat.registration import revive_couriers
from cross_agent_chat.roster import (
    BROKER_CAPACITY_REFUSAL,
    FIRST_PROVIDERS,
    PEER_PROVIDERS,
    PEERS_REQUEST,
    broker_roster,
)
from cross_agent_chat.tailnet import (
    LOCAL_BROKER_HOST,
    LOCAL_BROKER_PORT,
    TAILNET_PORT,
    local_tailnet_address,
    valid_tailnet_address,
)
from cross_agent_chat.tracking import inspect_remote_receiving
from cross_agent_chat.wire import MAX_FRAME_BYTES, emit_frame_safely, read_frame, state_root

MAX_BROKER_CONNECTIONS = 16
MAX_BROKER_CONNECTIONS_PER_PEER = 2
MAX_BROKER_REFUSAL_WORKERS = 4
TAILNET_BIND_RETRY_SECONDS = 5.0
TAILNET_REFRESH_POLL_SECONDS = 0.1
COURIER_CHECK_SECONDS = 10.0
REFUSAL_WRITE_TIMEOUT_SECONDS = 1.0
PEEK_REQUEST_DEADLINE_SECONDS = 5.0
PEEK_STALL_WAIT_MIN_SECONDS = 0.005
PEEK_STALL_WAIT_MAX_SECONDS = 0.1


@dataclass(slots=True)
class BrokerAdmission:
    """Bound global and per-peer work before executor submission."""

    capacity: threading.BoundedSemaphore = field(
        default_factory=lambda: threading.BoundedSemaphore(MAX_BROKER_CONNECTIONS)
    )
    lock: threading.Lock = field(default_factory=threading.Lock)
    by_peer: dict[str, int] = field(default_factory=dict)

    def acquire(self, peer_address: str) -> bool:
        if not self.capacity.acquire(blocking=False):
            return False
        with self.lock:
            active = self.by_peer.get(peer_address, 0)
            if active >= MAX_BROKER_CONNECTIONS_PER_PEER:
                self.capacity.release()
                return False
            self.by_peer[peer_address] = active + 1
        return True

    def release(self, peer_address: str) -> None:
        with self.lock:
            active = self.by_peer.get(peer_address, 0)
            if active <= 1:
                self.by_peer.pop(peer_address, None)
            else:
                self.by_peer[peer_address] = active - 1
        self.capacity.release()


def broker_bindings() -> list[tuple[str, int]]:
    """Return the exact interfaces owned by this broker process."""
    bindings = [(LOCAL_BROKER_HOST, LOCAL_BROKER_PORT)]
    tailnet_address = local_tailnet_address()
    if tailnet_address is not None:
        bindings.append((tailnet_address, TAILNET_PORT))
    return bindings


def bind_broker_listener(
    binding: tuple[str, int], *, allow_unavailable: bool = False
) -> socket.socket | None:
    """Bind one listener, deferring only a Tailnet address that is not ready yet."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(binding)
        server.listen(16)
        server.setblocking(False)
    except OSError as error:
        server.close()
        if allow_unavailable and error.errno == errno.EADDRNOTAVAIL:
            return None
        raise
    return server


def _roster_for_0_6(roster: dict[str, object], flags: set[str]) -> dict[str, object]:
    """Withhold what a 0.6 reader did not ask for; it refuses the whole roster otherwise.

    Sessions keep the version they loaded until they restart. Delete this once no
    0.6 session can still be open.
    """
    if "include_local_discovery" not in flags and roster["local_discovery"] != "complete":
        raise ChatError("local peer discovery is incomplete; use an exact recipient handle")
    codex = ("codex_stop_bound", "stop_bound")
    devin = ("devin_stop_or_prompt_bound", "devin_prompt_bound")
    fallbacks = {
        "codex_daemon_input": ("include_owning_daemon", codex),
        "devin_tool_boundary": ("include_devin_tool_boundary", devin),
        "devin_acp_hosted": ("include_devin_acp_host", devin),
    }
    fields = {
        "delivery_mode": "include_delivery_mode",
        "delivery_mechanism": "include_delivery_mechanism",
        "consumer_kind": "include_delivery_mechanism",
        "current_boundary": "include_current_boundary",
    }
    peers: list[dict[str, str]] = []
    for item in cast(list[dict[str, str]], roster["peers"]):
        row = dict(item)
        if (
            row["delivery_mode"] == "devin_acp_hosted"
            and row["delivery_mechanism"] == "devin_tool_boundary"
            and "include_devin_acp_host" not in flags
        ):
            row["delivery_mode"] = "devin_tool_boundary"
        flag, older = fallbacks.get(row["delivery_mode"], ("include_delivery_mode", None))
        if older is not None and flag not in flags:
            row["delivery_mode"], row["delivery_mechanism"] = older
        peers.append(
            {
                key: value
                for key, value in row.items()
                if key not in fields or {fields[key], "include_delivery_mode"} <= flags
            }
        )
    view: dict[str, object] = {"schema_version": SCHEMA_VERSION, "peers": peers}
    if "include_local_discovery" in flags:
        view["local_discovery"] = roster["local_discovery"]
    return view


def handle_broker_request(root: Path, raw: object, peer_address: str) -> dict[str, object]:
    """Handle one validated Tailnet broker request without recursive discovery."""
    if not isinstance(raw, dict):
        raise ChatError("Tailnet broker request is invalid")
    request = cast(dict[object, object], raw)
    operation = request.get("operation")
    if operation == "health" and set(request) == {"schema_version", "operation"}:
        if request.get("schema_version") != SCHEMA_VERSION or peer_address != LOCAL_BROKER_HOST:
            raise ChatError("Tailnet broker request is invalid")
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "READY",
            "pid": os.getpid(),
            "version": __version__,
            "module_path": str(Path(__file__).resolve()),
        }
    if operation == "peers":
        flags = {key for key in request if isinstance(key, str) and key.startswith("include_")}
        handle = request.get("handle")
        if request.get("schema_version") != SCHEMA_VERSION or not (
            handle is None
            or (isinstance(handle, str) and re.fullmatch(r"[0-9a-f]{64}", handle) is not None)
        ):
            raise ChatError("Tailnet broker request is invalid")
        valid_tailnet_address(peer_address)
        current = set(PEERS_REQUEST) <= set(request)
        providers = PEER_PROVIDERS - {
            name for name in ("devin", "agy", "external") if f"include_{name}" not in flags
        }
        if not current:
            providers &= FIRST_PROVIDERS
        roster = broker_roster(
            root, handle=handle, titles="include_title" in flags, providers=providers
        )
        return roster if current else _roster_for_0_6(roster, flags)
    inspect_fields = {
        "schema_version",
        "operation",
        "event_id",
        "target_key",
        "target_generation",
    }
    if operation == "inspect" and set(request) == inspect_fields:
        # One read-only status question from a permitted peer: it answers with body-free
        # volatile state and never authorizes, enqueues, wakes, acknowledges, or reorders.
        valid_tailnet_address(peer_address)
        inspect_values = cast(dict[str, object], request)
        if request.get("schema_version") != SCHEMA_VERSION or not all(
            isinstance(inspect_values[field], str)
            for field in ("event_id", "target_key", "target_generation")
        ):
            raise ChatError("Tailnet broker request is invalid")
        return inspect_remote_receiving(
            root,
            event_id=cast(str, inspect_values["event_id"]),
            target_key=cast(str, inspect_values["target_key"]),
            target_generation=cast(str, inspect_values["target_generation"]),
        )
    authorization_fields = {
        "schema_version",
        "operation",
        "event_id",
        "source_alias",
        "source_generation",
        "target_key",
        "target_generation",
        "payload_digest",
    }
    if operation == "authorize" and set(request) == authorization_fields:
        valid_tailnet_address(peer_address)
        values = cast(dict[str, object], request)
        string_fields = authorization_fields - {"schema_version", "operation"}
        if request.get("schema_version") != SCHEMA_VERSION or not all(
            isinstance(values[field], str) for field in string_fields
        ):
            raise ChatError("Tailnet broker request is invalid")
        return authorize_remote(
            root,
            event_id=cast(str, values["event_id"]),
            source_alias=cast(str, values["source_alias"]),
            source_generation=cast(str, values["source_generation"]),
            target_key=cast(str, values["target_key"]),
            target_generation=cast(str, values["target_generation"]),
            payload_digest=cast(str, values["payload_digest"]),
        )
    if operation == "receive" and set(request) == {
        "schema_version",
        "operation",
        "envelope",
    }:
        envelope = request.get("envelope")
        if request.get("schema_version") != SCHEMA_VERSION or not isinstance(envelope, str):
            raise ChatError("Tailnet broker request is invalid")
        return receive_remote(root, envelope, valid_tailnet_address(peer_address))
    raise ChatError("Tailnet broker request is invalid")


def serve_broker_connection(root: Path, connection: socket.socket, peer_address: str) -> None:
    """Serve one bounded request on an accepted localhost connection."""
    connection.settimeout(5.0)
    try:
        raw: object = json.loads(read_frame(connection))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ChatError("Tailnet broker request is invalid") from error
    emit_frame_safely(connection, handle_broker_request(root, raw, peer_address))


def _parse_peeked(buffered: bytes) -> dict[object, object] | None:
    if b"\n" not in buffered or len(buffered) > MAX_FRAME_BYTES:
        return None
    try:
        raw: object = json.loads(buffered.split(b"\n", 1)[0])
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return cast(dict[object, object], raw) if isinstance(raw, dict) else None


def _ready_request(connection: socket.socket) -> dict[object, object] | None:
    """A complete request already buffered, or None while it is still incomplete."""
    try:
        buffered = connection.recv(65536, socket.MSG_PEEK | socket.MSG_DONTWAIT)
    except OSError:
        return None
    return _parse_peeked(buffered)


def _peeked_request(
    connection: socket.socket,
) -> tuple[dict[object, object], float] | None:
    """Copy the buffered request frame and its deadline, or None if incomplete."""
    deadline = time.monotonic() + PEEK_REQUEST_DEADLINE_SECONDS
    buffered = b""
    stall_wait = PEEK_STALL_WAIT_MIN_SECONDS
    while b"\n" not in buffered and len(buffered) <= MAX_FRAME_BYTES:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        connection.settimeout(remaining)
        try:
            peeked = connection.recv(65536, socket.MSG_PEEK)
        except OSError:
            return None
        if not peeked:
            return None
        if len(peeked) > len(buffered):
            buffered = peeked
            stall_wait = PEEK_STALL_WAIT_MIN_SECONDS
            continue
        # The buffer did not grow, so the socket stays readable and an immediate re-peek
        # would spin on the same fragment; wait a bounded, growing interval instead.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(stall_wait, remaining))
        stall_wait = min(stall_wait * 2, PEEK_STALL_WAIT_MAX_SECONDS)
    request = _parse_peeked(buffered)
    return (request, deadline) if request is not None else None


def probe_broker_connection(root: Path, connection: socket.socket, peer_address: str) -> None:
    """Serve an overflowed authorize, refuse anything else before reading it."""
    peeked = _peeked_request(connection)
    if peeked is None:
        # Still incomplete and nothing consumed: drop silently.
        return
    request, deadline = peeked
    if request.get("operation") != "authorize":
        # The request was only peeked, never consumed, so the capacity refusal cannot be
        # confused with a response to a request that was read.
        connection.settimeout(REFUSAL_WRITE_TIMEOUT_SECONDS)
        emit_frame_safely(connection, BROKER_CAPACITY_REFUSAL)
        return
    try:
        # Consuming the peeked frame uses what remains of the probe deadline, so the
        # reserve hold is not doubled.
        raw: object = json.loads(read_frame(connection, deadline=deadline))
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ChatError("Tailnet broker request is invalid") from error
    emit_frame_safely(connection, handle_broker_request(root, raw, peer_address))


def _serve_and_close(
    root: Path,
    connection: socket.socket,
    peer_address: str,
    admission: BrokerAdmission,
) -> None:
    with connection:
        try:
            serve_broker_connection(root, connection, peer_address)
        except (ChatError, OSError):
            return
        finally:
            admission.release(peer_address)


def _probe_and_close(
    root: Path,
    connection: socket.socket,
    peer_address: str,
    admission: BrokerAdmission,
) -> None:
    with connection:
        try:
            probe_broker_connection(root, connection, peer_address)
        except (ChatError, OSError):
            return
        finally:
            admission.release(peer_address)


def _refuse_and_close(connection: socket.socket, budget: threading.BoundedSemaphore) -> None:
    """Tell one overflowed connection it was refused, then close, bounded."""
    try:
        connection.settimeout(REFUSAL_WRITE_TIMEOUT_SECONDS)
        emit_frame_safely(connection, BROKER_CAPACITY_REFUSAL)
        # A bare close with unread request bytes can reset before the
        # refusal arrives; the half-close orders it ahead of the FIN.
        with suppress(OSError):
            connection.shutdown(socket.SHUT_WR)
    except OSError:
        pass
    finally:
        connection.close()
        budget.release()


def _refuse_overflow(
    connection: socket.socket,
    refusals: tuple[Executor, threading.BoundedSemaphore] | None,
) -> bool:
    if refusals is None:
        return False
    refusal_workers, refusal_budget = refusals
    if not refusal_budget.acquire(blocking=False):
        return False
    refusal_workers.submit(_refuse_and_close, connection, refusal_budget)
    return True


def dispatch_broker_connection(
    workers: Executor,
    root: Path,
    connection: socket.socket,
    peer_address: str,
    admission: BrokerAdmission,
    callbacks: tuple[Executor, BrokerAdmission] | None = None,
    refusals: tuple[Executor, threading.BoundedSemaphore] | None = None,
) -> bool:
    """Give each accepted connection an independent bounded worker."""
    if admission.acquire(peer_address):
        workers.submit(_serve_and_close, root, connection, peer_address, admission)
        return True
    # A complete buffered request names its lane without consuming a byte, so an
    # overflowed non-authorize request is refused without spending a callback seat.
    ready = _ready_request(connection)
    if ready is not None and ready.get("operation") != "authorize":
        if _refuse_overflow(connection, refusals):
            return True
        connection.close()
        return False
    # A receive handler holds its admission while it waits on an authorization
    # callback to the sender's broker, which needs admission there too. Reciprocal
    # traffic could fill both budgets and fail every send as unknown, so overflow
    # connections get one bounded reserve lane that serves only authorize requests.
    if callbacks is not None:
        callback_workers, callback_admission = callbacks
        if callback_admission.acquire(peer_address):
            callback_workers.submit(
                _probe_and_close, root, connection, peer_address, callback_admission
            )
            return True
    # Nothing was admitted and no byte was read, so no effect is possible: send the
    # capacity refusal rather than an ambiguous close that leaves the send unknown.
    # The writer budget keeps a flood of refusals from owning unbounded workers.
    if _refuse_overflow(connection, refusals):
        return True
    connection.close()
    return False


def dispatch_ready_brokers(
    workers: Executor,
    root: Path,
    readable: list[socket.socket],
    admission: BrokerAdmission,
    callbacks: tuple[Executor, BrokerAdmission] | None = None,
    refusals: tuple[Executor, threading.BoundedSemaphore] | None = None,
) -> int:
    """Accept each ready listener without letting one vanished connection stall the broker."""
    dispatched = 0
    for server in readable:
        try:
            connection, peer = server.accept()
        except (BlockingIOError, ConnectionAbortedError, InterruptedError):
            continue
        if dispatch_broker_connection(
            workers,
            root,
            connection,
            cast(tuple[str, int], peer)[0],
            admission,
            callbacks,
            refusals,
        ):
            dispatched += 1
    return dispatched


def keep_couriers(root: Path) -> None:
    """Bring dead couriers back for as long as the broker runs, which launchd keeps alive."""
    while True:
        try:
            revive_couriers(root)
        except Exception as error:  # the next look may succeed; the broker must go on either way
            print(f"couriers could not be checked: {error!r}", file=sys.stderr, flush=True)
        time.sleep(COURIER_CHECK_SECONDS)


def broker_server(state_root_value: str | None) -> None:
    """Serve localhost and, when available, this Mac's private Tailnet address."""
    root = state_root(state_root_value)
    servers: list[socket.socket] = []
    try:
        local_server = bind_broker_listener((LOCAL_BROKER_HOST, LOCAL_BROKER_PORT))
        if local_server is None:  # Defensive: the required local bind never permits deferral.
            raise RuntimeError("local broker listener could not be created")
        servers.append(local_server)
        threading.Thread(target=keep_couriers, args=(root,), name="couriers", daemon=True).start()
        tailnet_binding: tuple[str, int] | None = None
        tailnet_server: socket.socket | None = None
        admission = BrokerAdmission()
        callback_admission = BrokerAdmission()
        refusal_budget = threading.BoundedSemaphore(MAX_BROKER_CONNECTIONS)
        with (
            ThreadPoolExecutor(
                max_workers=MAX_BROKER_CONNECTIONS,
                thread_name_prefix="cross-agent-chat",
            ) as workers,
            ThreadPoolExecutor(
                max_workers=MAX_BROKER_CONNECTIONS,
                thread_name_prefix="cross-agent-chat-callback",
            ) as callback_workers,
            ThreadPoolExecutor(
                max_workers=MAX_BROKER_REFUSAL_WORKERS,
                thread_name_prefix="cross-agent-chat-refusal",
            ) as refusal_workers,
            ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="cross-agent-chat-refresh",
            ) as refresh_workers,
        ):
            refresh: Future[list[tuple[str, int]]] | None = refresh_workers.submit(broker_bindings)
            next_refresh_at: float | None = None
            while True:
                if refresh is not None and refresh.done():
                    current_bindings = refresh.result()
                    desired_tailnet = current_bindings[1] if len(current_bindings) == 2 else None
                    if tailnet_server is not None and desired_tailnet != tailnet_binding:
                        servers.remove(tailnet_server)
                        tailnet_server.close()
                        tailnet_server = None
                        tailnet_binding = None
                    if desired_tailnet is not None and desired_tailnet != tailnet_binding:
                        replacement = bind_broker_listener(desired_tailnet, allow_unavailable=True)
                        if replacement is not None:
                            servers.append(replacement)
                            tailnet_server = replacement
                            tailnet_binding = desired_tailnet
                    refresh = None
                    next_refresh_at = time.monotonic() + TAILNET_BIND_RETRY_SECONDS
                if (
                    refresh is None
                    and next_refresh_at is not None
                    and time.monotonic() >= next_refresh_at
                ):
                    refresh = refresh_workers.submit(broker_bindings)
                    next_refresh_at = None
                timeout = TAILNET_BIND_RETRY_SECONDS
                if refresh is not None:
                    timeout = min(timeout, TAILNET_REFRESH_POLL_SECONDS)
                elif next_refresh_at is not None:
                    timeout = max(0.0, next_refresh_at - time.monotonic())
                selectable_servers = [local_server] if refresh is not None else servers
                readable, _, _ = select.select(selectable_servers, [], [], timeout)
                dispatch_ready_brokers(
                    workers,
                    root,
                    readable,
                    admission,
                    (callback_workers, callback_admission),
                    (refusal_workers, refusal_budget),
                )
    finally:
        for server in servers:
            server.close()
