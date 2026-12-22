"""Isolated two-broker admission trials over loopback TCP.

Each ``_Machine`` owns a state root, registered Codex routes, real unix-socket
courier stubs, and a real broker listener running the production accept,
admission, and request-handling path. The two machines exchange traffic over
loopback TCP; every accepted connection is labelled with the peer's fixed
Tailnet address, exactly as a real broker sees one remote node.
"""

from __future__ import annotations

import inspect
import json
import os
import select
import socket
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

import pytest

import cross_agent_chat.core as core_module
from cross_agent_chat import roster, tailnet, wire
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    Registry,
    Route,
    UnknownDeliveryError,
    session_key,
)
from cross_agent_chat.intents import IntentStore
from cross_agent_chat.recipient import remote_token
from cross_agent_chat.roster import BROKER_CAPACITY_REFUSAL, Target
from cross_agent_chat.sending import send
from cross_agent_chat.tailnet import TAILNET_PORT, TailnetIdentity
from cross_agent_chat.tailnet_broker import (
    MAX_BROKER_CONNECTIONS,
    MAX_BROKER_CONNECTIONS_PER_PEER,
    MAX_BROKER_REFUSAL_WORKERS,
    BrokerAdmission,
    dispatch_broker_connection,
    dispatch_ready_brokers,
)
from cross_agent_chat.wire import emit_frame_safely, read_frame

MAX_TARGET_COUNT = 12
_ADDRESS_A = "100.64.0.11"
_ADDRESS_B = "100.64.0.12"
_ADDRESS_C = "100.64.0.13"
_ADDRESS_D = "100.64.0.14"
_NODE_IDS = {
    "alpha": "nAlpha",
    "bravo": "nBravo",
    "charlie": "nCharlie",
    "delta": "nDelta",
}
_NODE_ADDRESSES = {
    "nAlpha": _ADDRESS_A,
    "nBravo": _ADDRESS_B,
    "nCharlie": _ADDRESS_C,
    "nDelta": _ADDRESS_D,
}
_CAPACITY_LABEL = "ChatError:recipient broker is at capacity; nothing was delivered; send again"
_PRE_EFFECT_LABEL_PREFIX = "ChatError:remote target rejected the message before provider effect"
_REVALIDATION_LABEL = (
    "ChatError:recipient is unavailable or changed; nothing was delivered; "
    "call chat_peers and choose the recipient again"
)


class _PeerListener(socket.socket):
    """Label every accepted loopback connection with one fixed Tailnet peer."""

    def __init__(self, peer_label: str) -> None:
        super().__init__(socket.AF_INET, socket.SOCK_STREAM)
        self._peer_label = peer_label

    def accept(self) -> tuple[socket.socket, tuple[str, int]]:
        connection, _peer = super().accept()
        return connection, (self._peer_label, 0)


def _courier_loop(path: Path, route: Route, stop: threading.Event, accept_delay: float) -> None:
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    old_umask = os.umask(0o077)
    try:
        server.bind(str(path))
    finally:
        os.umask(old_umask)
    path.chmod(0o600)
    server.listen(8)
    server.settimeout(0.05)
    try:
        while not stop.is_set():
            try:
                connection, _peer = server.accept()
            except TimeoutError:
                continue
            with connection:
                connection.settimeout(5.0)
                try:
                    raw: object = json.loads(read_frame(connection))
                except (ChatError, OSError, json.JSONDecodeError):
                    continue
                if not isinstance(raw, dict) or raw.get("generation") != route.generation:
                    continue
                operation = raw.get("operation")
                if operation == "health":
                    emit_frame_safely(
                        connection,
                        {
                            "schema_version": SCHEMA_VERSION,
                            "status": "READY",
                            "generation": route.generation,
                            "alias": route.alias,
                        },
                    )
                elif operation == "accept":
                    if accept_delay > 0:
                        time.sleep(accept_delay)
                    emit_frame_safely(
                        connection,
                        {
                            "schema_version": SCHEMA_VERSION,
                            "event_id": raw.get("event_id"),
                            "status": "TRANSPORT_ACCEPTED",
                            "to": route.alias,
                            "provider": route.provider,
                        },
                    )
    finally:
        server.close()


def _broker_loop(
    listener: socket.socket,
    root: Path,
    stop: threading.Event,
) -> None:
    admission = BrokerAdmission()
    callback_admission = BrokerAdmission()
    refusal_budget = threading.BoundedSemaphore(MAX_BROKER_CONNECTIONS)
    # The harness also runs against a broker without the reserve lane, which
    # reproduces the starvation; such a broker takes no reserve parameters.
    parameters = inspect.signature(dispatch_ready_brokers).parameters
    reserve_supported = "callbacks" in parameters
    refusal_supported = "refusals" in parameters
    with (
        ThreadPoolExecutor(max_workers=MAX_BROKER_CONNECTIONS) as workers,
        ThreadPoolExecutor(max_workers=MAX_BROKER_CONNECTIONS) as callback_workers,
        ThreadPoolExecutor(max_workers=MAX_BROKER_REFUSAL_WORKERS) as refusal_workers,
    ):
        while not stop.is_set():
            readable, _, _ = select.select([listener], [], [], 0.05)
            if readable and refusal_supported:
                dispatch_ready_brokers(
                    workers,
                    root,
                    readable,
                    admission,
                    (callback_workers, callback_admission),
                    (refusal_workers, refusal_budget),
                )
            elif readable and reserve_supported:
                dispatch_ready_brokers(
                    workers,
                    root,
                    readable,
                    admission,
                    (callback_workers, callback_admission),
                )
            elif readable:
                dispatch_ready_brokers(workers, root, readable, admission)


@dataclass
class _Machine:
    name: str
    address: str
    node_id: str
    root: Path
    source: Route
    targets: list[Route]
    listener: _PeerListener
    stop: threading.Event
    threads: list[threading.Thread] = field(default_factory=list)
    remote_targets: list[Target] = field(default_factory=list)

    @property
    def port(self) -> int:
        return int(self.listener.getsockname()[1])


def _remote_target(route: Route, address: str, node_id: str) -> Target:
    return Target(
        alias=route.alias,
        provider=route.provider,
        device=route.device,
        project=route.project,
        generation=route.generation,
        session_key=session_key(route.provider, route.session_id),
        remote=True,
        tailnet_address=address,
        tailnet_node_id=node_id,
    )


def _build_machine(
    name: str,
    address: str,
    peer_label: str,
    base: Path,
    target_count: int,
    accept_delay: float = 0.0,
) -> _Machine:
    root = base / f"{name}-state"
    workdir = base / f"{name}-work"
    workdir.mkdir(mode=0o700)
    registry = Registry(root)
    source = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device=name,
        cwd=str(workdir),
        pid=os.getpid(),
    )
    registry.upsert(source)
    targets = [
        Route.create(
            provider="codex",
            session_id=str(uuid4()),
            device=name,
            cwd=str(workdir),
            pid=os.getpid(),
        )
        for _ in range(target_count)
    ]
    stop = threading.Event()
    threads: list[threading.Thread] = []
    for route in targets:
        registry.upsert(route)
        thread = threading.Thread(
            target=_courier_loop,
            args=(wire.socket_path(root, route), route, stop, accept_delay),
            daemon=True,
        )
        thread.start()
        threads.append(thread)
    listener = _PeerListener(peer_label)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    listener.setblocking(False)
    machine = _Machine(
        name=name,
        address=address,
        node_id=_NODE_IDS[name],
        root=root,
        source=source,
        targets=targets,
        listener=listener,
        stop=stop,
        threads=threads,
    )
    broker = threading.Thread(target=_broker_loop, args=(listener, root, stop), daemon=True)
    broker.start()
    machine.threads.append(broker)
    return machine


def _stop_machines(machines: list[_Machine]) -> None:
    for machine in machines:
        machine.stop.set()
    for machine in machines:
        for thread in machine.threads:
            thread.join(timeout=5.0)
        machine.listener.close()
        for route in machine.targets:
            wire.socket_path(machine.root, route).unlink(missing_ok=True)


_caller = threading.local()


@dataclass
class _TrialResult:
    direction: str
    label: str
    seconds: float


def _run_send(
    machine: _Machine,
    target: Target,
    release: threading.Event,
    results: list[_TrialResult],
) -> None:
    _caller.machine = machine
    release.wait(timeout=10.0)
    started = time.monotonic()
    try:
        if target.tailnet_node_id is None:
            raise AssertionError("remote trial target lacks a node id")
        token = remote_token(target.tailnet_node_id, target.session_key, target.generation)
        response = send(machine.root, machine.source, token, "admission trial")
        label = str(response.get("status"))
    except UnknownDeliveryError:
        label = "UNKNOWN_DELIVERY"
    except ChatError as error:
        label = f"ChatError:{error}"
    results.append(_TrialResult(machine.name, label, time.monotonic() - started))


_REAL_REQUEST_TAILNET = wire.request_tailnet
_REAL_STATE_LOCK = core_module.state_lock


@contextmanager
def _wired_tailnet(
    monkeypatch: pytest.MonkeyPatch,
    ports: dict[str, int],
    authorize_parties: int = 0,
) -> Iterator[list[float]]:
    """Route Tailnet addresses to loopback ports and time every state-lock wait."""
    gate = threading.Event()
    gate_lock = threading.Lock()
    gate_arrived = 0

    def routed(
        address: str,
        payload: dict[str, object],
        *,
        port: int = TAILNET_PORT,
        timeout: float = 2.0,
    ) -> dict[str, object]:
        nonlocal gate_arrived
        if (
            not gate.is_set()
            and isinstance(payload, dict)
            and payload.get("operation") == "authorize"
        ):
            with gate_lock:
                gate_arrived += 1
                if gate_arrived >= authorize_parties:
                    gate.set()
            # The gate only rendez-vous the first authorize_parties callbacks;
            # a later caller passes immediately instead of straddling a new
            # barrier generation for a bound it can never fill.
            gate.wait(timeout=15.0)
        return _REAL_REQUEST_TAILNET("127.0.0.1", payload, port=ports[address], timeout=timeout)

    def discovered(
        *,
        include_delivery_mode: bool = False,
        include_title: bool = False,
        include_devin: bool = True,
        identity: TailnetIdentity | None = None,
    ) -> tuple[list[Target], bool]:
        machine = _caller.machine
        return list(machine.remote_targets), True

    def identity() -> TailnetIdentity:
        # Every thread sees the whole node directory; only the send thread's
        # own machine supplies the self node id minted into the reply token.
        machine = getattr(_caller, "machine", None)
        return TailnetIdentity(
            self_node_id=None if machine is None else machine.node_id,
            peers=dict(_NODE_ADDRESSES),
        )

    lock_waits: list[float] = []

    @contextmanager
    def timed_state_lock(root: Path, name: str) -> Iterator[None]:
        started = time.monotonic()
        with _REAL_STATE_LOCK(root, name):
            lock_waits.append(time.monotonic() - started)
            yield

    monkeypatch.setattr(wire, "request_tailnet", routed)
    monkeypatch.setattr(tailnet, "tailnet_identity", identity)
    monkeypatch.setattr(roster, "_remote_discovery", discovered)
    monkeypatch.setattr(core_module, "state_lock", timed_state_lock)
    yield lock_waits


def _run_reciprocal_level(
    machine_a: _Machine,
    machine_b: _Machine,
    level: int,
) -> tuple[list[_TrialResult], float]:
    release = threading.Event()
    results: list[_TrialResult] = []
    started = time.monotonic()
    threads = [
        threading.Thread(
            target=_run_send,
            args=(machine, target, release, results),
            daemon=True,
        )
        for machine in (machine_a, machine_b)
        for target in machine.remote_targets[:level]
    ]
    for thread in threads:
        thread.start()
    release.set()
    for thread in threads:
        thread.join(timeout=30.0)
    wall = time.monotonic() - started
    assert not any(thread.is_alive() for thread in threads), "send thread outlived its bound"
    return results, wall


def _count_labels(results: list[_TrialResult], direction: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for result in results:
        if result.direction != direction:
            continue
        counts[result.label] = counts.get(result.label, 0) + 1
    return counts


def test_reciprocal_admission_levels(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    machine_a = _build_machine("alpha", _ADDRESS_A, _ADDRESS_B, tmp_path, MAX_TARGET_COUNT)
    machine_b = _build_machine("bravo", _ADDRESS_B, _ADDRESS_A, tmp_path, MAX_TARGET_COUNT)
    machine_a.remote_targets = [
        _remote_target(route, _ADDRESS_B, "nBravo") for route in machine_b.targets
    ]
    machine_b.remote_targets = [
        _remote_target(route, _ADDRESS_A, "nAlpha") for route in machine_a.targets
    ]
    ports = {machine.address: machine.port for machine in (machine_a, machine_b)}
    try:
        for level in (1, 3, 6, 12):
            seated = min(level, MAX_BROKER_CONNECTIONS_PER_PEER)
            with _wired_tailnet(monkeypatch, ports, authorize_parties=2 * seated) as lock_waits:
                results, wall = _run_reciprocal_level(machine_a, machine_b, level)
            for direction in (machine_a.name, machine_b.name):
                counts = _count_labels(results, direction)
                print(
                    f"level={level} direction={direction} wall={wall:.3f}s "
                    f"max_lock_wait={max(lock_waits, default=0.0):.4f}s {counts}"
                )
                admitted = counts.get("TRANSPORT_ACCEPTED", 0)
                # Seats recycle as sends finish, so more than `seated` sends may
                # complete; the invariant is that every send is decided -- a
                # seat holder either completes or reports a truthful pre-effect
                # refusal -- and at least one send per direction makes it all
                # the way through the reverse authorization path.
                assert admitted >= 1, (
                    f"level {level} {direction}: no send completed through the "
                    f"callback path, got {counts}"
                )
                assert sum(counts.values()) == level
                assert all(
                    label.startswith(_PRE_EFFECT_LABEL_PREFIX)
                    or label
                    in {
                        "TRANSPORT_ACCEPTED",
                        _CAPACITY_LABEL,
                        _REVALIDATION_LABEL,
                    }
                    for label in counts
                ), f"level {level} {direction} produced an undecided send: {counts}"
            assert wall < 20.0, f"level {level} did not finish in bounded time"
            for machine in (machine_a, machine_b):
                unresolved = [
                    intent.status
                    for intent in IntentStore(machine.root).intents()
                    if intent.status in {"PENDING", "REMOTE_AUTHORIZED", "UNKNOWN_DELIVERY"}
                ]
                assert unresolved == [], f"{machine.name} left unresolved intents: {unresolved}"
    finally:
        _stop_machines([machine_a, machine_b])


def test_slow_and_offline_peers_amid_reciprocal_traffic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    machine_a = _build_machine("alpha", _ADDRESS_A, _ADDRESS_B, tmp_path, 1)
    machine_b = _build_machine("bravo", _ADDRESS_B, _ADDRESS_A, tmp_path, 1)
    machine_c = _build_machine("charlie", _ADDRESS_C, _ADDRESS_A, tmp_path, 1, accept_delay=0.5)
    closed = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    closed.bind(("127.0.0.1", 0))
    dead_port = int(closed.getsockname()[1])
    closed.close()
    machine_a.remote_targets = [
        _remote_target(machine_b.targets[0], _ADDRESS_B, "nBravo"),
        _remote_target(machine_c.targets[0], _ADDRESS_C, "nCharlie"),
        Target(
            alias="codex@delta:delta-work:delta",
            provider="codex",
            device="delta",
            project="delta-work",
            generation=str(uuid4()),
            session_key="d" * 64,
            remote=True,
            tailnet_address=_ADDRESS_D,
            tailnet_node_id="nDelta",
        ),
    ]
    machine_b.remote_targets = [_remote_target(machine_a.targets[0], _ADDRESS_A, "nAlpha")]
    ports = {
        _ADDRESS_A: machine_a.port,
        _ADDRESS_B: machine_b.port,
        _ADDRESS_C: machine_c.port,
        _ADDRESS_D: dead_port,
    }
    release = threading.Event()
    results: list[_TrialResult] = []
    try:
        with _wired_tailnet(monkeypatch, ports):
            threads = [
                threading.Thread(
                    target=_run_send,
                    args=(machine_a, target, release, results),
                    daemon=True,
                )
                for target in machine_a.remote_targets
            ]
            threads.append(
                threading.Thread(
                    target=_run_send,
                    args=(machine_b, machine_b.remote_targets[0], release, results),
                    daemon=True,
                )
            )
            started = time.monotonic()
            for thread in threads:
                thread.start()
            release.set()
            for thread in threads:
                thread.join(timeout=30.0)
            wall = time.monotonic() - started
        assert not any(thread.is_alive() for thread in threads)
        labels = _count_labels(results, machine_a.name)
        assert labels["TRANSPORT_ACCEPTED"] == 2, labels
        refused = [
            result.label
            for result in results
            if result.direction == machine_a.name and result.label.startswith("ChatError:")
        ]
        # A token send to a dead endpoint fails re-attestation before any
        # intent or transport attempt, so its refusal is truthful and no
        # delivery journal entry can exist for it.
        assert refused == [
            "ChatError:Cross Agent Chat is not running on the recipient's Mac; "
            "nothing was delivered"
        ], labels
        assert _count_labels(results, machine_b.name) == {"TRANSPORT_ACCEPTED": 1}
        assert 0.5 <= wall < 20.0
        offline_events = [
            intent
            for intent in IntentStore(machine_a.root).intents()
            if intent.target_key == "d" * 64
        ]
        assert offline_events == []
    finally:
        _stop_machines([machine_a, machine_b, machine_c])


@contextmanager
def _lanes() -> Iterator[
    tuple[
        ThreadPoolExecutor,
        tuple[ThreadPoolExecutor, BrokerAdmission],
        tuple[ThreadPoolExecutor, threading.BoundedSemaphore],
    ]
]:
    with (
        ThreadPoolExecutor(max_workers=MAX_BROKER_CONNECTIONS) as workers,
        ThreadPoolExecutor(max_workers=MAX_BROKER_CONNECTIONS) as callback_workers,
        ThreadPoolExecutor(max_workers=MAX_BROKER_REFUSAL_WORKERS) as refusal_workers,
    ):
        yield (
            workers,
            (callback_workers, BrokerAdmission()),
            (refusal_workers, threading.BoundedSemaphore(MAX_BROKER_CONNECTIONS)),
        )


def test_authorize_callback_is_answered_when_peer_budget_is_full(tmp_path: Path) -> None:
    """The minimal reproduction: two in-flight receive handlers exhaust one peer's
    budget, and the reverse authorization they wait on must still be served."""
    peer = "100.64.0.11"
    admission = BrokerAdmission()
    held: list[socket.socket] = []
    with _lanes() as (workers, callbacks, refusals):
        for _ in range(MAX_BROKER_CONNECTIONS_PER_PEER):
            client, server_side = socket.socketpair()
            held.append(client)
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
        client, server_side = socket.socketpair()
        try:
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            client.sendall(
                b'{"schema_version":1,"operation":"authorize",'
                b'"event_id":"00000000-0000-4000-8000-000000000001",'
                b'"source_alias":"codex@peer:proj:peer",'
                b'"source_generation":"00000000-0000-4000-8000-000000000002",'
                b'"target_key":"' + b"a" * 64 + b'",'
                b'"target_generation":"00000000-0000-4000-8000-000000000003",'
                b'"payload_digest":"' + b"b" * 64 + b'"}\n'
            )
            client.settimeout(5.0)
            response = json.loads(client.recv(4096))
            assert response != BROKER_CAPACITY_REFUSAL
            assert response["status"] == "REFUSED"
            assert response["event_id"] == "00000000-0000-4000-8000-000000000001"
        finally:
            client.close()
            for held_client in held:
                held_client.close()


def test_overflow_forward_connection_gets_capacity_refusal(tmp_path: Path) -> None:
    """An overflowed non-authorize request is refused before a byte is read."""
    peer = "100.64.0.11"
    admission = BrokerAdmission()
    held: list[socket.socket] = []
    with _lanes() as (workers, callbacks, refusals):
        for _ in range(MAX_BROKER_CONNECTIONS_PER_PEER):
            client, server_side = socket.socketpair()
            held.append(client)
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
        client, server_side = socket.socketpair()
        try:
            client.sendall(b'{"schema_version":1,"operation":"peers"}\n')
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            client.settimeout(5.0)
            assert json.loads(read_frame(client)) == BROKER_CAPACITY_REFUSAL
        finally:
            client.close()
            for held_client in held:
                held_client.close()


def test_overload_frame_is_never_sent_after_request_bytes(tmp_path: Path) -> None:
    """Once a request is read and dispatched, its response is never the refusal."""
    peer = "100.64.0.11"
    admission = BrokerAdmission()
    with _lanes() as (workers, callbacks, refusals):
        client, server_side = socket.socketpair()
        try:
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            client.sendall(
                b'{"schema_version":1,"operation":"authorize",'
                b'"event_id":"00000000-0000-4000-8000-000000000001",'
                b'"source_alias":"codex@peer:proj:peer",'
                b'"source_generation":"00000000-0000-4000-8000-000000000002",'
                b'"target_key":"' + b"a" * 64 + b'",'
                b'"target_generation":"00000000-0000-4000-8000-000000000003",'
                b'"payload_digest":"' + b"b" * 64 + b'"}\n'
            )
            client.settimeout(5.0)
            response = json.loads(read_frame(client))
            assert response != BROKER_CAPACITY_REFUSAL
            assert response["event_id"] == "00000000-0000-4000-8000-000000000001"
        finally:
            client.close()


def test_overload_refusal_frame_bytes(tmp_path: Path) -> None:
    """The refused connection receives exactly the fixed capacity refusal frame."""
    peer = "100.64.0.11"
    admission = BrokerAdmission()
    held: list[socket.socket] = []
    with _lanes() as (workers, callbacks, refusals):
        for _ in range(2 * MAX_BROKER_CONNECTIONS_PER_PEER):
            client, server_side = socket.socketpair()
            held.append(client)
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
        client, server_side = socket.socketpair()
        try:
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            expected = (
                json.dumps(BROKER_CAPACITY_REFUSAL, separators=(",", ":"), ensure_ascii=False)
                + "\n"
            ).encode()
            client.settimeout(5.0)
            received = b""
            while not received.endswith(b"\n"):
                received += client.recv(4096)
            assert received == expected
            assert json.loads(received) == BROKER_CAPACITY_REFUSAL
        finally:
            client.close()
            for held_client in held:
                held_client.close()


def test_refusal_writer_budget_is_bounded(tmp_path: Path) -> None:
    """An exhausted refusal-writer budget falls back to a silent close."""
    peer = "100.64.0.11"
    admission = BrokerAdmission()
    held: list[socket.socket] = []
    with _lanes() as (workers, callbacks, refusals):
        for _ in range(2 * MAX_BROKER_CONNECTIONS_PER_PEER):
            client, server_side = socket.socketpair()
            held.append(client)
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
        _workers, refusal_budget = refusals
        for _ in range(MAX_BROKER_CONNECTIONS):
            assert refusal_budget.acquire(blocking=False)
        assert not refusal_budget.acquire(blocking=False)
        client, server_side = socket.socketpair()
        try:
            assert not dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            client.settimeout(5.0)
            assert client.recv(4096) == b""
        finally:
            client.close()
            for _ in range(MAX_BROKER_CONNECTIONS):
                refusal_budget.release()
        client, server_side = socket.socketpair()
        try:
            assert dispatch_broker_connection(
                workers, tmp_path, server_side, peer, admission, callbacks, refusals
            )
            client.settimeout(5.0)
            assert json.loads(read_frame(client)) == BROKER_CAPACITY_REFUSAL
        finally:
            client.close()
            for held_client in held:
                held_client.close()
