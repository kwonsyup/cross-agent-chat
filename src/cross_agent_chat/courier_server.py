"""The courier process: serve one session's private socket until the session ends."""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import Final, cast
from uuid import uuid4

from cross_agent_chat import (
    __version__,
    codex_desktop,
    couriers,
    devin,
    iterm2_bridge,
    ownership,
    wire,
)
from cross_agent_chat.claude_runtime import COURIER_ENV_KEYS
from cross_agent_chat.codex import CodexConsumerKind, CodexCourier, native_thread_consumer_kind
from cross_agent_chat.codex_daemon import CodexDaemonIngress, discover_daemon_ingress
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    Inbox,
    Provider,
    Registry,
    Route,
    canonical_cwd,
    valid_uuid,
)
from cross_agent_chat.native_helper import (
    NATIVE_QUEUE_BINARY_ENV_VAR,
    NATIVE_QUEUE_ENV_VALUE,
    NATIVE_QUEUE_ENV_VAR,
    NativeHelperStore,
)

# The hook that starts a courier completes the handshake within COURIER_STARTUP_SECONDS.
# One killed halfway would otherwise leave a courier that answers "unavailable" for as
# long as the provider process lives, and that keeps peer discovery incomplete.
ABANDONED_STARTUP_SECONDS: Final = couriers.COURIER_STARTUP_SECONDS * 2

Request = dict[str, object]


def courier_server(
    *,
    provider: str,
    state_root_value: str,
    session_id: str,
    cwd: str,
    generation: str,
    pid: int,
) -> None:
    root = wire.state_root(state_root_value)
    candidates = [
        route
        for route in Registry(root).routes()
        if route.provider == provider
        and route.session_id == session_id
        and route.cwd == canonical_cwd(cwd)
        and route.generation == valid_uuid(generation, "route generation")
        and route.pid == pid
    ]
    if len(candidates) != 1:
        raise ChatError("courier route is not current")
    route = candidates[0]
    listener, lock_descriptor = _bind(root, route)
    _CourierServer(root, route, listener, lock_descriptor).run()


def _bind(root: Path, route: Route) -> tuple[socket.socket, int]:
    """Take the session's lock and bind its socket, or leave nothing behind."""
    path = wire.socket_path(root, route)
    lock_descriptor = couriers._acquire_courier_lock(wire.courier_lock_path(root, route))
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    # The socket must be born 0600: a courier killed before a post-bind
    # chmod would strand a 0700 socket no reclaim could ever clear.
    old_umask = os.umask(0o177)
    try:
        listener.bind(str(path))
    except BaseException:
        listener.close()
        os.close(lock_descriptor)
        raise
    finally:
        os.umask(old_umask)
    try:
        couriers._record_courier_socket(lock_descriptor, path)
    except BaseException:
        # A bound socket its lock never recorded could never be reclaimed.
        listener.close()
        os.close(lock_descriptor)
        with suppress(OSError):
            path.unlink()
        raise
    return listener, lock_descriptor


def _codex_paths(
    root: Path, route: Route
) -> tuple[CodexCourier, CodexConsumerKind, CodexDaemonIngress | None]:
    """Decide how this Codex session can take a message."""
    environment = dict(os.environ)
    helper_lineage = NativeHelperStore(root).is_helper_lineage(route)
    consumer_kind: CodexConsumerKind = "unknown"
    daemon_ingress = None
    if not helper_lineage:
        with suppress(ChatError, OSError):
            binary = ownership._courier_owner_binary(root, route)
            if binary is not None and binary.is_file() and binary.name == "codex":
                consumer_kind = native_thread_consumer_kind(
                    binary=binary,
                    environment={
                        **environment,
                        "CODEX_HOME": route.profile_root
                        or ownership.recipient_profile_root("codex"),
                    },
                    thread_id=route.session_id,
                    deadline=time.monotonic() + couriers.NATIVE_TITLE_TIMEOUT_SECONDS,
                )
        with suppress(ChatError, OSError):
            binary = ownership._courier_owner_binary(root, route)
            if binary is not None:
                daemon_ingress = discover_daemon_ingress(binary, environment, route)
    if route.client is not None:
        consumer_kind = "interactive"
    courier = CodexCourier(
        alias=route.logical_alias or route.alias,
        generation=route.generation,
        inbox=Inbox(root, route),
        # A daemon owns its thread: an embedded app-server cannot queue for it, so the
        # fallback there is the inbox.
        native_queue=(
            None
            if daemon_ingress is not None or route.client is not None
            else _native_queue(root, route, helper_lineage)
        ),
        native_helper=helper_lineage,
        provider="codex",
        consumer_kind=consumer_kind,
    )
    return courier, consumer_kind, daemon_ingress


def _native_queue(
    root: Path, route: Route, helper_lineage: bool
) -> tuple[Path, dict[str, str], str] | None:
    helped = (
        helper_lineage
        and ownership._route_owner_current(root, route)
        and codex_desktop.native_desktop_bundle(route.pid) is not None
    )
    bound_binary = os.environ.get(NATIVE_QUEUE_BINARY_ENV_VAR)
    if bound_binary is None or not (
        helped or os.environ.get(NATIVE_QUEUE_ENV_VAR) == NATIVE_QUEUE_ENV_VALUE
    ):
        return None
    try:
        binary = Path(bound_binary).resolve(strict=True)
    except OSError as error:
        raise ChatError("Codex native queue is unavailable") from error
    environment = {
        key: os.environ[key] for key in (*COURIER_ENV_KEYS, "CODEX_HOME") if key in os.environ
    }
    return binary, environment, route.session_id


class _CourierServer:
    """Serves requests on bounded worker seats; at most one delivery runs at a time."""

    def __init__(
        self, root: Path, route: Route, listener: socket.socket, lock_descriptor: int
    ) -> None:
        self.root = root
        self.route = route
        self.listener = listener
        self.lock_descriptor = lock_descriptor
        self.path = wire.socket_path(root, route)
        self.bound = self.path.lstat()
        self.courier: CodexCourier | None = None
        self.consumer_kind: CodexConsumerKind | None = None
        self.daemon_ingress: CodexDaemonIngress | None = None
        if route.provider == "codex":
            self.courier, self.consumer_kind, self.daemon_ingress = _codex_paths(root, route)
        elif route.provider in {"devin", "agy"}:
            self.courier = CodexCourier(
                alias=route.logical_alias or route.alias,
                generation=route.generation,
                inbox=Inbox(root, route),
                provider=cast(Provider, route.provider),
            )
        self.stop_deferred_reason: str | None = None
        # One opaque incarnation per process, so a reader can tell a restarted
        # courier from the one that may have accepted an earlier event.
        self.incarnation = str(uuid4())
        self.stopping = threading.Event()
        self.bootstrapped = threading.Event()
        # Non-blocking: a second accept is refused as busy rather than queued.
        self.accept_lock = threading.Lock()
        self.admission = threading.BoundedSemaphore(couriers.COURIER_CONNECTION_LIMIT)
        self.refusal_budget = threading.BoundedSemaphore(couriers.COURIER_REFUSAL_WORKERS)
        self.handlers: dict[str, Callable[[Request], Request | None]] = {
            "bootstrap": self.on_bootstrap,
            "inspect": self.on_inspect,
            "health": self.on_health,
            "defer_stop": self.on_defer_stop,
            "reject_exec_pending": self.on_reject_exec_pending,
            "shutdown": self.on_shutdown,
            "native_dispatch": self.on_native_dispatch,
            "native_dispatch_ack": self.on_native_dispatch_ack,
            "peek": self.on_peek,
            "ack": self.on_ack,
        }

    def run(self) -> None:
        # Many listers probe health while a delivery runs; the backlog matches the
        # broker's, so an ordinary burst queues rather than refuses.
        self.listener.listen(couriers.COURIER_CONNECTION_LIMIT)
        self.listener.settimeout(1.0)
        workers = ThreadPoolExecutor(
            max_workers=couriers.COURIER_CONNECTION_LIMIT,
            thread_name_prefix="cross-agent-chat-conn",
        )
        refusals = ThreadPoolExecutor(
            max_workers=couriers.COURIER_REFUSAL_WORKERS,
            thread_name_prefix="cross-agent-chat-refusal",
        )
        abandoned_at = time.monotonic() + ABANDONED_STARTUP_SECONDS
        try:
            while not self.stopping.is_set() and ownership._route_current(self.root, self.route):
                if not self.bootstrapped.is_set() and time.monotonic() > abandoned_at:
                    self.forget_route()
                    return
                try:
                    connection, _ = self.listener.accept()
                except TimeoutError:
                    continue
                if self.admission.acquire(blocking=False):
                    self.submit(workers, self.serve, connection, self.admission)
                elif self.refusal_budget.acquire(blocking=False):
                    self.submit(refusals, self.refuse, connection, self.refusal_budget)
                else:
                    # No seat left: the connection closes before a request byte is
                    # read, so no effect is possible.
                    connection.close()
        finally:
            workers.shutdown(wait=True)
            refusals.shutdown(wait=True)
            self.close()

    @staticmethod
    def submit(
        pool: ThreadPoolExecutor,
        service: Callable[[socket.socket], None],
        connection: socket.socket,
        seat: threading.BoundedSemaphore,
    ) -> None:
        def seated() -> None:
            try:
                with connection:
                    service(connection)
            finally:
                seat.release()

        try:
            pool.submit(seated)
        except BaseException:
            seat.release()
            raise

    def forget_route(self) -> None:
        route = self.route
        Registry(self.root).remove(
            route.provider, route.session_id, route.pid, generation=route.generation
        )

    def close(self) -> None:
        if self.courier is not None:
            if self.courier.consumer_kind == "exec" and Registry(self.root).current(self.route):
                self.reject_pending(self.courier)
            self.courier.clear()
        self.listener.close()
        with suppress(FileNotFoundError):
            current = self.path.lstat()
            if (current.st_dev, current.st_ino) == (self.bound.st_dev, self.bound.st_ino):
                self.path.unlink()
        os.close(self.lock_descriptor)

    # --- Connections

    def read_request(self, connection: socket.socket, timeout: float) -> Request | None:
        connection.settimeout(timeout)
        try:
            raw = json.loads(wire.read_frame(connection))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ChatError):
            return None
        if (
            not isinstance(raw, dict)
            or raw.get("schema_version") != SCHEMA_VERSION
            or raw.get("generation") != self.route.generation
        ):
            return None
        return cast(Request, raw)

    def serve(self, connection: socket.socket) -> None:
        request = self.read_request(
            connection,
            wire.SOCKET_TIMEOUT_SECONDS
            if self.bootstrapped.is_set()
            else couriers.BOOTSTRAP_FRAME_TIMEOUT_SECONDS,
        )
        operation = None if request is None else request.get("operation")
        if request is None or not isinstance(operation, str):
            return
        if operation == "accept":
            self.accept(connection, request)
            return
        handler = self.handlers.get(operation)
        response = None if handler is None else handler(request)
        if response is None:
            return
        if operation == "bootstrap":
            try:
                wire.emit_frame(connection, response)
            except OSError:
                return
            # Ready only once the acknowledgement was delivered, so a failed emit never
            # leaves the courier admitting effects. Shutdown publishes the other way round.
            self.bootstrapped.set()
        else:
            wire.emit_frame_safely(connection, response)

    def refuse(self, connection: socket.socket) -> None:
        """Answer one overflowed connection as busy; anything but an accept just closes."""
        request = self.read_request(connection, couriers.COURIER_REFUSAL_FRAME_SECONDS)
        if (
            request is not None
            and request.get("operation") == "accept"
            and isinstance(request.get("message"), str)
        ):
            self.refuse_event(connection, request, couriers.COURIER_BUSY_PRE_EFFECT_REASON)

    def refuse_event(self, connection: socket.socket, request: Request, reason: str) -> None:
        event_id = self.event_id(request)
        if event_id is not None:
            wire.emit_frame_safely(
                connection,
                {
                    "schema_version": SCHEMA_VERSION,
                    "event_id": event_id,
                    "status": "PRE_EFFECT_REJECTED",
                    "provider": self.route.provider,
                    "error": reason,
                },
            )

    @staticmethod
    def event_id(request: Request) -> str | None:
        value = request.get("event_id")
        try:
            return valid_uuid(value, "event id") if isinstance(value, str) else None
        except ChatError:
            return None

    def accept(self, connection: socket.socket, request: Request) -> None:
        event_id, message = request.get("event_id"), request.get("message")
        if not isinstance(event_id, str) or not isinstance(message, str):
            return
        if not self.bootstrapped.is_set():
            self.refuse_event(connection, request, "session courier is still bootstrapping")
        elif not self.accept_lock.acquire(blocking=False):
            self.refuse_event(connection, request, couriers.COURIER_BUSY_PRE_EFFECT_REASON)
        else:
            try:
                # Recheck at admission: shutdown sets `stopping` before acknowledging, so
                # no effect can start once STOPPED is visible.
                if self.stopping.is_set() or not ownership._route_current(self.root, self.route):
                    self.refuse_event(
                        connection, request, couriers.COURIER_STOPPED_PRE_EFFECT_REASON
                    )
                    return
                response = couriers.courier_accept(
                    self.route,
                    self.courier,
                    event_id,
                    message,
                    daemon_ingress=self.daemon_ingress,
                    consumer_kind=self.consumer_kind,
                )
                # Record the receipt before answering: a caller whose read fails
                # after the provider hand-off needs it to settle the event later.
                couriers._record_transport_receipt(self.root, self.route, response)
                wire.emit_frame_safely(connection, response)
                if response.get("status") == "TRANSPORT_ACCEPTED":
                    self.wake_parked_pane()
            finally:
                self.accept_lock.release()

    def wake_parked_pane(self) -> None:
        if (
            self.courier is None
            or self.courier.inbox is None
            or not iterm2_bridge.pane_identity(self.root, self.route)
        ):
            return
        native_wake = (self.daemon_ingress is not None and self.daemon_ingress.available) or (
            self.route.provider in {"agy", "devin"}
            and devin.acp_host_observed(self.root, self.route)
        )
        iterm2_bridge.wake_if_parked(self.root, self.route, native_wake=native_wake)

    # --- Requests. Each returns its reply, or None to close without one.

    def reply(self, status: str, **fields: object) -> Request:
        return {
            "schema_version": SCHEMA_VERSION,
            "status": status,
            "generation": self.route.generation,
            **fields,
        }

    def on_bootstrap(self, _request: Request) -> Request:
        return self.reply("BOOTSTRAPPED")

    def on_inspect(self, request: Request) -> Request | None:
        """Read-only: never enqueues, wakes, acknowledges or reorders."""
        if not self.bootstrapped.is_set():
            return self.reply("UNAVAILABLE")
        event_id = self.event_id(request)
        if event_id is None:
            return None
        reason = self.stop_deferred_reason
        return self.reply(
            "INSPECTED",
            courier_version=__version__,
            courier_incarnation=self.incarnation,
            **({"reason": reason} if reason is not None else {}),
            **(
                self.courier.inspect(event_id)
                if self.courier is not None
                else {"event_state": "no_courier_queue"}
            ),
        )

    def on_health(self, request: Request) -> Request:
        if not self.bootstrapped.is_set():
            return self.reply("UNAVAILABLE")
        health = couriers.courier_health(
            self.root,
            self.route,
            self.courier,
            daemon_ingress=self.daemon_ingress,
            consumer_kind=(
                self.courier.consumer_kind if self.courier is not None else self.consumer_kind
            ),
        )
        if request.get("include_direct_delivery_mode") is True:
            health["direct_delivery_mode"] = couriers._delivery_mode(self.route, self.courier)
        return health

    def on_defer_stop(self, request: Request) -> Request | None:
        reason = request.get("reason")
        if self.route.provider != "codex" or not isinstance(reason, str) or not reason:
            return None
        self.stop_deferred_reason = reason
        return self.reply("STOP_DEFERRED", reason=reason)

    def on_reject_exec_pending(self, request: Request) -> Request | None:
        if (
            self.route.provider != "codex"
            or self.courier is None
            or request.get("consumer_kind") != "exec"
        ):
            return None
        if not self.courier.update_consumer_kind("exec"):
            return self.reply("EXEC_KIND_CONFLICT")
        rejected, unknown = self.reject_pending(self.courier)
        return self.reply(
            "EXEC_PENDING_REJECTED",
            event_ids=rejected,
            unknown_event_ids=unknown,
            reason=couriers.COURIER_EXEC_PENDING_REFUSAL_REASON,
        )

    def reject_pending(self, courier: CodexCourier) -> tuple[list[str], list[str]]:
        rejected, unknown = courier.reject_pending()
        couriers._mark_exec_stop_events(self.root, rejected, "PRE_EFFECT_REJECTED")
        couriers._mark_exec_stop_events(self.root, unknown, "UNKNOWN_DELIVERY")
        return rejected, unknown

    def on_shutdown(self, _request: Request) -> Request:
        # Publish the stop before acknowledging it: no caller that saw STOPPED can race a
        # worker into starting a new effect. If the emit fails, the stop still stands.
        self.stopping.set()
        return {"schema_version": SCHEMA_VERSION, "status": "STOPPED"}

    def on_native_dispatch(self, request: Request) -> Request | None:
        event_id = request.get("event_id")
        if self.route.provider != "codex" or self.courier is None or not isinstance(event_id, str):
            return None
        try:
            message = self.courier.native_dispatch_message(event_id)
        except ChatError as error:
            return self.reply("UNAVAILABLE", error=str(error))
        return self.reply("NATIVE_DISPATCH", event_id=event_id, message=message)

    def on_native_dispatch_ack(self, request: Request) -> Request | None:
        event_id = request.get("event_id")
        if self.route.provider != "codex" or self.courier is None or not isinstance(event_id, str):
            return None
        try:
            self.courier.acknowledge([event_id])
        except ChatError:
            return None  # no reply tells the caller nothing was acknowledged
        return self.reply("NATIVE_DISPATCH_ACKED", event_id=event_id)

    def on_peek(self, _request: Request) -> Request | None:
        return None if self.courier is None else self.reply("PEEKED", messages=self.courier.peek())

    def on_ack(self, request: Request) -> Request | None:
        event_ids = request.get("event_ids")
        if (
            self.courier is None
            or not isinstance(event_ids, list)
            or not all(isinstance(item, str) for item in event_ids)
        ):
            return None
        try:
            self.courier.acknowledge(cast(list[str], event_ids))
        except ChatError:
            return None  # no reply tells the caller nothing was acknowledged
        return {
            "schema_version": SCHEMA_VERSION,
            "status": "ACKNOWLEDGED",
            "event_ids": event_ids,
        }
