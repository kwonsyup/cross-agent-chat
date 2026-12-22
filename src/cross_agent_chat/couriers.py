"""One courier process per session: start, reclaim, serve and report health."""

from __future__ import annotations

import errno
import fcntl
import json
import os
import shutil
import socket
import stat
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import BinaryIO, Final, Literal, cast, get_args
from uuid import uuid4

from cross_agent_chat import (
    __version__,
    claude_runtime,
    codex_desktop,
    devin,
    iterm2_bridge,
    ownership,
    wire,
)
from cross_agent_chat.claude_runtime import (
    AGENTS_TIMEOUT_SECONDS,
    COURIER_ENV_KEYS,
    DISCOVERY_TIMEOUT_SECONDS,
    SEND_TIMEOUT_SECONDS,
    ClaudeAgentUnlisted,
    ClaudeSendMessageRefused,
    ClaudeSendMessageUnknownDelivery,
    courier_environment,
)
from cross_agent_chat.codex import CodexConsumerKind, CodexCourier, native_thread_consumer_kind
from cross_agent_chat.codex_daemon import (
    CodexDaemonIngress,
    DaemonMethodUnavailable,
    discover_daemon_ingress,
)
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    DeliveryReceiptStore,
    Inbox,
    IntentStatus,
    IntentStore,
    Provider,
    Registry,
    Route,
    bounded_message,
    canonical_cwd,
    session_key,
    valid_uuid,
)
from cross_agent_chat.core import UnknownDeliveryError as UnknownDeliveryError
from cross_agent_chat.devin import DevinCurrentBoundary, DevinSubagentStore
from cross_agent_chat.native_helper import (
    NATIVE_QUEUE_BINARY_ENV_VAR,
    NATIVE_QUEUE_ENV_VALUE,
    NATIVE_QUEUE_ENV_VAR,
    NativeHelperStore,
)

ACCEPT_TIMEOUT_SECONDS: Final = (
    2 * AGENTS_TIMEOUT_SECONDS + DISCOVERY_TIMEOUT_SECONDS + SEND_TIMEOUT_SECONDS + 5.0
)


COURIER_STARTUP_SECONDS: Final = 15.0


MAX_COURIER_DIAGNOSTIC_BYTES: Final = 1024


BOOTSTRAP_FRAME_TIMEOUT_SECONDS: Final = 0.1


COURIER_BUSY_PRE_EFFECT_REASON: Final = "session courier is busy with another delivery"


COURIER_EXEC_PRE_EFFECT_REASON: Final = (
    "Codex exec session is non-deliverable; no interactive consumer is available"
)


COURIER_EXEC_PENDING_REFUSAL_REASON: Final = (
    "Codex exec session is non-deliverable; queued event was refused before provider handoff"
)


# A frame whose read finished after shutdown or a route generation change was
# never admitted to an effect; the pre-effect rejection tells its sender so.
COURIER_STOPPED_PRE_EFFECT_REASON: Final = "session courier stopped before admitting a delivery"


# Each accepted courier connection gets one bounded worker seat for its whole
# service, so a slow provider call or a trickled frame cannot block the listener.
# The seat count matches the listen backlog; beyond it a connection is refused.
COURIER_CONNECTION_LIMIT: Final = 16


COURIER_REFUSAL_WORKERS: Final = 4


COURIER_REFUSAL_FRAME_SECONDS: Final = 1.0


NATIVE_TITLE_TIMEOUT_SECONDS: Final = 2.0


DeliveryMode = Literal[
    "agy_acp_hosted",
    "agy_invocation_bound",
    "claude_native_cross_session",
    "codex_stop_bound",
    "codex_experimental_queue",
    "codex_daemon_input",
    "devin_stop_or_prompt_bound",
    "devin_tool_boundary",
    "devin_acp_hosted",
]


DeliveryMechanism = Literal[
    "agy_hook",
    "claude_native",
    "native_helper",
    "direct_queue",
    "owning_daemon",
    "stop_bound",
    "devin_prompt_bound",
    "devin_tool_boundary",
    "devin_acp_host",
]


DELIVERY_MODES: Final = frozenset(get_args(DeliveryMode))


DELIVERY_MECHANISMS: Final = frozenset(get_args(DeliveryMechanism))


CONSUMER_KINDS: Final = frozenset({"interactive", "exec", "unknown"})


def _handover_anchored_route(root: Path, route: Route) -> Route:
    """Carry a validated anchored route through courier recovery only.

    The route is returned unchanged, so a session whose cwd changed keeps the
    original cwd until it restarts. A gone courier respawns on the same socket; a
    busy or answering one is left alone. A dead courier's socket is removed only when
    its lifetime lock proves no courier still owns that exact inode.
    """
    try:
        bootstrap = wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "bootstrap",
                "generation": route.generation,
            },
            timeout=0.5,
        )
    except ChatError as error:
        cause = error.__cause__
        missing = not wire.socket_path(root, route).exists()
        refused = isinstance(cause, OSError) and cause.errno == errno.ECONNREFUSED
        if not missing and not refused:
            # A busy courier may still own an accepted provider effect.
            return route
        # A refused connect is not proof of death: a live courier with a full backlog
        # refuses too. Only the released lifetime lock proves the socket is stale.
        if refused and not _reclaim_dead_courier_socket(root, route):
            return route
        _spawn_courier(root, route)
        return route
    if not wire._bootstrap_response(bootstrap, route):
        raise ChatError("existing courier ownership could not be verified")
    return route


def _owned_socket_identity(path: Path) -> tuple[int, int] | None:
    try:
        metadata = path.lstat()
    except OSError:
        return None
    if not stat.S_ISSOCK(metadata.st_mode) or metadata.st_uid != os.getuid():
        return None
    return metadata.st_dev, metadata.st_ino


def _acquire_courier_lock(path: Path) -> int:
    """Take the exclusive nonblocking flock proving this courier is alive.

    Keep the descriptor open for the courier's lifetime: the kernel drops the lock on
    any exit, including SIGKILL. The lock file is never unlinked, because removal
    could race a handover that already opened the old inode.
    """
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(descriptor, 0o600)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        os.close(descriptor)
        if error.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
            raise ChatError("session courier is already running") from error
        raise
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _record_courier_socket(descriptor: int, path: Path) -> None:
    """Record the bound socket's inode in the held lock; only that inode may be reclaimed."""
    metadata = path.lstat()
    payload = f"{metadata.st_dev} {metadata.st_ino}\n".encode()
    os.ftruncate(descriptor, 0)
    if os.write(descriptor, payload) != len(payload):
        raise OSError("courier lock record was truncated")


def _open_courier_lock(path: Path, flags: int) -> int | None:
    """Open a courier lifetime lock that is present and privately owned.

    Returns None when no lock file exists (an older courier; nothing can be proven).
    Anything other than this uid's own 0600 regular file fails closed.
    """
    try:
        descriptor = os.open(path, flags | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as error:
        raise ChatError("session courier socket is unsafe") from error
    try:
        metadata = os.fstat(descriptor)
        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_uid != os.getuid()
            or stat.S_IMODE(metadata.st_mode) != 0o600
        ):
            raise ChatError("session courier socket is unsafe")
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _try_courier_lock(descriptor: int) -> bool:
    """Take LOCK_EX without blocking; False while a live courier holds it."""
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        if error.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
            return False
        raise
    return True


def _lock_path_is_current(descriptor: int, path: Path) -> bool:
    """True only while the locked inode is still the lock path's entry.

    A same-uid process could replace the lock file while a live courier holds the old
    inode; locking an inode the path no longer names proves nothing.
    """
    try:
        current = path.lstat()
    except OSError:
        return False
    held = os.fstat(descriptor)
    return current.st_nlink >= 1 and (current.st_dev, current.st_ino) == (
        held.st_dev,
        held.st_ino,
    )


def _courier_lock_is_held(root: Path, route: Route) -> bool:
    """True while a same-generation courier demonstrably still lives.

    A missing lock file means an older courier, so this returns False and callers
    keep their pre-lock behaviour.
    """
    descriptor = _open_courier_lock(wire.courier_lock_path(root, route), os.O_RDWR)
    if descriptor is None:
        return False
    try:
        return not _try_courier_lock(descriptor)
    finally:
        os.close(descriptor)


def _recorded_socket_identity(descriptor: int) -> tuple[int, int] | None:
    """Parse the (dev, ino) a courier recorded in its lock; None if absent.

    Only the exact form ``"<dev> <ino>\\n"`` counts; anything else proves nothing.
    """
    try:
        content = os.pread(descriptor, 129, 0)
    except OSError:
        return None
    if len(content) == 129:
        return None
    try:
        text = content.decode("ascii")
    except UnicodeDecodeError:
        return None
    parts = text.strip().split(" ")
    if len(parts) != 2:
        return None
    try:
        device, inode = int(parts[0]), int(parts[1])
    except ValueError:
        return None
    if device < 0 or inode <= 0:
        return None
    if content != f"{device} {inode}\n".encode():
        return None
    return device, inode


def _reclaim_dead_courier_socket(root: Path, route: Route) -> bool:
    """Unlink a dead courier's leftover socket; True only when death is proven.

    Callers hold the per-session registration lock. A refused connect cannot tell a
    dead courier from one with a full backlog, so death is proven by taking its
    lifetime lock. A held lock, a missing lock file, or a socket inode the lock does
    not record returns False. On success the socket is unlinked and the lock released
    so the replacement courier can take it.
    """
    lock_path = wire.courier_lock_path(root, route)
    descriptor = _open_courier_lock(lock_path, os.O_RDWR)
    if descriptor is None:
        return False
    try:
        if not _try_courier_lock(descriptor):
            return False
        if not _lock_path_is_current(descriptor, lock_path):
            return False
        path = wire.socket_path(root, route)
        try:
            socket_metadata = path.lstat()
        except FileNotFoundError:
            return True
        except OSError as error:
            raise ChatError("session courier socket is unsafe") from error
        if not wire._is_owned_private_socket(socket_metadata):
            raise ChatError("session courier socket is unsafe")
        if _recorded_socket_identity(descriptor) != (
            socket_metadata.st_dev,
            socket_metadata.st_ino,
        ):
            return False
        path.unlink()
        return True
    finally:
        os.close(descriptor)


def _drain_courier_stderr(stream: BinaryIO, captured: bytearray) -> None:
    try:
        descriptor = stream.fileno()
        os.set_blocking(descriptor, False)
    except OSError:
        return
    drained = 0
    while drained < MAX_COURIER_DIAGNOSTIC_BYTES:
        try:
            chunk = os.read(descriptor, min(4096, MAX_COURIER_DIAGNOSTIC_BYTES - drained))
        except BlockingIOError:
            return
        except OSError:
            return
        if not chunk:
            return
        drained += len(chunk)
        remaining = MAX_COURIER_DIAGNOSTIC_BYTES - len(captured)
        if remaining > 0:
            captured.extend(chunk[:remaining])


def _courier_failure_phase(captured: bytearray) -> str:
    detail = bytes(captured).decode("utf-8", errors="replace").lower()
    if "courier route is not current" in detail:
        return "route"
    if "address already in use" in detail:
        return "socket-bind"
    if "native queue is unavailable" in detail:
        return "context"
    if "modulenotfounderror" in detail or "importerror" in detail:
        return "runtime"
    return "child"


def _reap_owned_courier(
    process: subprocess.Popen[bytes],
    root: Path,
    route: Route,
    path: Path,
    stderr: BinaryIO,
    captured: bytearray,
) -> None:
    """Stop and reap only the child and socket created for one failed registration."""
    socket_identity = _owned_socket_identity(path)
    _drain_courier_stderr(stderr, captured)
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=0.5)
        except subprocess.TimeoutExpired:
            process.kill()
            with suppress(subprocess.TimeoutExpired):
                process.wait(timeout=0.5)
    _drain_courier_stderr(stderr, captured)
    current_socket = _owned_socket_identity(path)
    if socket_identity is not None and current_socket == socket_identity:
        with suppress(FileNotFoundError):
            path.unlink()
    elif socket_identity is None and current_socket is not None and Registry(root).current(route):
        # The per-session registration lock still owns this exact route generation,
        # so a child that bound while termination began cannot leave a stale socket.
        with suppress(FileNotFoundError):
            path.unlink()
    with suppress(OSError):
        stderr.close()


def _spawn_courier(root: Path, route: Route) -> None:
    path = wire.socket_path(root, route)
    owner_binary = ownership._courier_owner_binary(root, route)
    if path.exists() or path.is_symlink():
        raise ChatError("session courier socket already exists")
    command = [
        str(wire.executable()),
        "_courier",
        "--provider",
        route.provider,
        "--state-root",
        str(root),
        "--session-id",
        route.session_id,
        "--cwd",
        route.cwd,
        "--generation",
        route.generation,
        "--pid",
        str(route.pid),
    ]
    if route.provider == "claude":
        environment = courier_environment()
        environment["CROSS_AGENT_CHAT_CLAUDE_BINARY"] = str(
            owner_binary or claude_runtime.claude_binary()
        )
    elif route.provider == "codex":
        environment = {
            key: os.environ[key]
            for key in (*COURIER_ENV_KEYS, "CODEX_HOME", NATIVE_QUEUE_ENV_VAR)
            if key in os.environ
        }
        environment["CODEX_HOME"] = route.profile_root or ownership.recipient_profile_root("codex")
        codex = str(owner_binary) if owner_binary is not None else shutil.which("codex")
        if codex is not None:
            with suppress(OSError):
                environment[NATIVE_QUEUE_BINARY_ENV_VAR] = str(Path(codex).resolve(strict=True))
    else:
        environment = {key: os.environ[key] for key in ("PATH", "HOME") if key in os.environ}
    try:
        read_descriptor, write_descriptor = os.pipe()
    except OSError as error:
        raise ChatError("session courier diagnostics could not start") from error
    try:
        os.set_blocking(write_descriptor, False)
    except OSError as error:
        os.close(read_descriptor)
        os.close(write_descriptor)
        raise ChatError("session courier diagnostics could not start") from error
    stderr = os.fdopen(read_descriptor, "rb", buffering=0)
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=write_descriptor,
            env=environment,
            close_fds=True,
            start_new_session=True,
        )
    except OSError as error:
        stderr.close()
        raise ChatError("session courier could not start") from error
    finally:
        with suppress(OSError):
            os.close(write_descriptor)
    captured = bytearray()
    try:
        deadline = time.monotonic() + COURIER_STARTUP_SECONDS
        while time.monotonic() < deadline:
            _drain_courier_stderr(stderr, captured)
            if process.poll() is not None:
                raise ChatError(
                    "session courier exited before local bootstrap"
                    f" ({_courier_failure_phase(captured)})"
                )
            try:
                remaining = max(0.1, deadline - time.monotonic())
                response = wire.request_socket(
                    path,
                    {
                        "schema_version": SCHEMA_VERSION,
                        "operation": "bootstrap",
                        "generation": route.generation,
                    },
                    timeout=remaining,
                )
                if wire._bootstrap_response(response, route):
                    return
                time.sleep(0.02)
            except ChatError:
                time.sleep(0.02)
        raise ChatError("session courier did not complete local bootstrap")
    except BaseException:
        _reap_owned_courier(process, root, route, path, stderr, captured)
        raise
    finally:
        with suppress(OSError):
            stderr.close()


def devin_tool_boundary_path(root: Path, route: Route) -> Path:
    """Private marker that this route's loaded Devin session ran the tool hook."""

    return root / f"devin-tool-boundary-{valid_uuid(route.generation, 'route generation')}"


def courier_accept(
    route: Route,
    courier: CodexCourier | None,
    event_id: str,
    message: str,
    *,
    daemon_ingress: CodexDaemonIngress | None = None,
    consumer_kind: CodexConsumerKind | None = None,
) -> dict[str, object]:
    """Attempt one provider delivery and report its exact effect boundary."""
    try:
        identifier = valid_uuid(event_id, "event id")
        body = bounded_message(message)
        if route.provider == "codex":
            if consumer_kind == "exec":
                raise ChatError(COURIER_EXEC_PRE_EFFECT_REASON)
            if daemon_ingress is not None and daemon_ingress.available:
                try:
                    if route.client is not None:
                        if courier is None or courier.inbox is None:
                            raise ChatError("Codex launch binding is unavailable")
                        response = daemon_ingress.accept(identifier, body, root=courier.inbox.root)
                    else:
                        response = daemon_ingress.accept(identifier, body)
                except DaemonMethodUnavailable:
                    # The provider explicitly refused the method before input.
                    pass
                else:
                    if response.get("status") == "TRANSPORT_ACCEPTED" and courier is not None:
                        courier.retire(identifier)
                    return response
            if courier is None:
                raise ChatError("Codex courier is unavailable")
            return courier.accept(identifier, body)
        if route.provider in {"devin", "agy"}:
            if courier is None:
                raise ChatError(f"{route.provider.title()} inbox is unavailable")
            return courier.accept(identifier, body)
        agent = claude_runtime.exact_agent(route.session_id, route.cwd)
        target_ref = claude_runtime.discover_target_ref(agent["name"])
        if claude_runtime.exact_agent(route.session_id, route.cwd) != agent:
            raise ChatError("Claude target changed during discovery")
        target_alias = claude_runtime.claude_alias(route.device, route.project, agent)
        claude_runtime.sendmessage(target_ref, body, wire.executable())
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": identifier,
            "status": "TRANSPORT_ACCEPTED",
            "to": route.logical_alias or target_alias,
            "provider": "claude",
        }
    except ClaudeSendMessageUnknownDelivery as error:
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": event_id,
            "status": "UNKNOWN_DELIVERY",
            "provider": route.provider,
            "diagnostic": f"claude_{error.phase}",
        }
    except UnknownDeliveryError:
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": event_id,
            "status": "UNKNOWN_DELIVERY",
            "provider": route.provider,
        }
    except ChatError as error:
        safe_error = (
            "Claude SendMessage was refused before delivery"
            if isinstance(error, ClaudeSendMessageRefused)
            else str(error)
        )
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": event_id,
            "status": "PRE_EFFECT_REJECTED",
            "provider": route.provider,
            "error": safe_error,
        }


def _record_transport_receipt(root: Path, route: Route, response: dict[str, object]) -> None:
    """Durably record one transport acceptance for later confirmation.

    The caller's answer can be lost after the provider hand-off (timeout, kill, emit
    failure); the receipt proves the effect afterward. It binds the event id to the
    addressed (key, generation) plus this courier's own identity, which differs for a
    native helper. Only TRANSPORT_ACCEPTED writes a receipt, and a bookkeeping
    failure never changes the answer already computed.
    """
    if response.get("status") != "TRANSPORT_ACCEPTED":
        return
    event_id = response.get("event_id")
    if not isinstance(event_id, str):
        return
    try:
        identifier = valid_uuid(event_id, "event id")
        targets = [
            {
                "target_key": session_key(route.provider, route.session_id),
                "target_generation": route.generation,
                "provider": route.provider,
            }
        ]
        for binding in NativeHelperStore(root).bindings():
            if (
                binding.state == "REGISTERED"
                and binding.helper_session_id == route.session_id
                and binding.helper_generation == route.generation
            ):
                targets.append(
                    {
                        "target_key": session_key("codex", binding.original_session_id),
                        "target_generation": binding.original_generation,
                        "provider": "codex",
                    }
                )
        DeliveryReceiptStore(root).record(event_id=identifier, targets=targets)
    except (ChatError, OSError):
        pass


def pre_effect_error(response: dict[str, object], event_id: str, provider: str) -> str | None:
    if set(response) != {"schema_version", "event_id", "status", "provider", "error"}:
        return None
    error = response.get("error")
    if (
        response.get("schema_version") != SCHEMA_VERSION
        or response.get("event_id") != event_id
        or response.get("status") != "PRE_EFFECT_REJECTED"
        or response.get("provider") != provider
        or not isinstance(error, str)
        or not error
        or any(character in error for character in "\r\n\0")
    ):
        return None
    try:
        if len(error.encode()) > 256:
            return None
    except UnicodeEncodeError:
        return None
    return error


def unknown_delivery_diagnostic(
    response: dict[str, object], event_id: str, provider: str
) -> str | None:
    diagnostic = response.get("diagnostic")
    if (
        set(response) != {"schema_version", "event_id", "status", "provider", "diagnostic"}
        or response.get("schema_version") != SCHEMA_VERSION
        or response.get("event_id") != event_id
        or response.get("status") != "UNKNOWN_DELIVERY"
        or response.get("provider") != provider
        or provider != "claude"
        or not isinstance(diagnostic, str)
        or diagnostic
        not in {
            "claude_pretool_gate_unobserved",
            "claude_pretool_gate_unreadable",
            "claude_pretool_gate_denied",
            "claude_pretool_gate_conflict",
            "claude_no_sendmessage_tool_use",
            "claude_multiple_sendmessage_tool_use",
            "claude_sendmessage_payload_mismatch",
            "claude_sendmessage_target_mismatch",
            "claude_sendmessage_message_mismatch",
            "claude_sendmessage_control_mismatch",
            "claude_sendmessage_type_mismatch",
            "claude_sendmessage_summary_mismatch",
            "claude_helper_stream_invalid",
            "claude_helper_timeout",
            "claude_helper_execution_failed",
            "claude_helper_exit_nonzero",
            "claude_receipt_invalid",
        }
    ):
        return None
    return diagnostic


def _delivery_mode(
    route: Route, courier: CodexCourier | None, *, native_helper: bool = False
) -> DeliveryMode:
    if route.provider == "claude":
        return "claude_native_cross_session"
    if route.provider == "agy":
        return "agy_invocation_bound"
    if route.provider == "devin":
        return "devin_stop_or_prompt_bound"
    return (
        "codex_experimental_queue"
        if native_helper or (courier is not None and courier.native_queue)
        else "codex_stop_bound"
    )


def _delivery_mechanism(
    route: Route, courier: CodexCourier | None, *, native_helper: bool = False
) -> DeliveryMechanism:
    """Name the exact delivery path behind one coarse delivery mode."""

    if route.provider == "claude":
        return "claude_native"
    if route.provider == "agy":
        return "agy_hook"
    if route.provider == "devin":
        return "devin_prompt_bound"
    if native_helper:
        return "native_helper"
    return "direct_queue" if courier is not None and courier.native_queue else "stop_bound"


def courier_health(
    root: Path,
    route: Route,
    courier: CodexCourier | None,
    *,
    daemon_ingress: CodexDaemonIngress | None = None,
    consumer_kind: CodexConsumerKind | None = None,
) -> dict[str, object]:
    """What this session's courier reports about itself; never a delivery."""
    reply: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "status": "READY",
        "generation": route.generation,
        "alias": route.logical_alias or route.alias,
    }
    if route.provider == "claude":
        try:
            agent = claude_runtime.exact_agent(route.session_id, route.cwd)
            reply["alias"] = route.logical_alias or claude_runtime.claude_alias(
                route.device, route.project, agent
            )
        except ChatError as error:
            # Claude listing no row at all for a live session means a hidden child: it keeps
            # its route but can never receive. Any other failure is only "not now".
            hidden = isinstance(error, ClaudeAgentUnlisted) and route.process_is_live()
            return {
                "schema_version": SCHEMA_VERSION,
                "status": "UNSUPPORTED" if hidden else "UNAVAILABLE",
                "generation": route.generation,
            }
    mode, mechanism = _delivery_path(root, route, courier, daemon_ingress)
    reply["delivery_mode"] = mode
    reply["delivery_mechanism"] = mechanism
    if route.provider == "codex" and consumer_kind is not None:
        reply["consumer_kind"] = consumer_kind
    if route.provider == "devin":
        reply["current_boundary"] = _devin_current_boundary(root, route)
    return reply


def _delivery_path(
    root: Path,
    route: Route,
    courier: CodexCourier | None,
    daemon_ingress: CodexDaemonIngress | None,
) -> tuple[DeliveryMode, DeliveryMechanism]:
    """The best delivery path this session has evidence for right now."""
    if route.provider == "agy" and devin.acp_host_observed(root, route):
        return "agy_acp_hosted", "agy_hook"
    if route.provider == "devin":
        tool_boundary = devin_tool_boundary_path(root, route).exists()
        if devin.acp_host_observed(root, route):
            # The tool boundary alone qualifies input during an active turn.
            return "devin_acp_hosted", (
                "devin_tool_boundary" if tool_boundary else "devin_acp_host"
            )
        if tool_boundary:
            return "devin_tool_boundary", "devin_tool_boundary"
    if daemon_ingress is not None and daemon_ingress.available:
        return "codex_daemon_input", "owning_daemon"
    helped = (
        route.provider == "codex"
        and NativeHelperStore(root).helper_for_original(route, Registry(root).routes()) is not None
    )
    return (
        _delivery_mode(route, courier, native_helper=helped),
        _delivery_mechanism(route, courier, native_helper=helped),
    )


def _devin_current_boundary(root: Path, route: Route) -> DevinCurrentBoundary:
    """Read the session's current receive restriction, conservatively.

    Unreadable lifecycle state is treated as the unobserved-launch hold: the report
    stays content-free and never releases a held body.
    """

    try:
        return DevinSubagentStore(root).restriction(route.session_id)
    except (ChatError, OSError):
        return "next_prompt_unobserved_launch"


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
    path = wire.socket_path(root, route)
    lock_descriptor = _acquire_courier_lock(wire.courier_lock_path(root, route))
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    # The socket must be born 0600: a courier killed before a post-bind
    # chmod would strand a 0700 socket no reclaim could ever clear.
    old_umask = os.umask(0o177)
    try:
        server.bind(str(path))
    except BaseException:
        server.close()
        os.close(lock_descriptor)
        raise
    finally:
        os.umask(old_umask)
    try:
        _record_courier_socket(lock_descriptor, path)
    except BaseException:
        # A bound socket its lock never recorded could never be reclaimed,
        # so a courier that fails here must not leave the path behind.
        server.close()
        os.close(lock_descriptor)
        with suppress(OSError):
            path.unlink()
        raise
    native_queue: tuple[Path, dict[str, str], str] | None = None
    consumer_kind: CodexConsumerKind | None = "unknown" if provider == "codex" else None
    stop_deferred_reason: str | None = None
    helper_lineage = provider == "codex" and NativeHelperStore(root).is_helper_lineage(route)
    helper_queue = False
    if helper_lineage:
        helper_queue = (
            ownership._route_owner_current(root, route)
            and codex_desktop.native_desktop_bundle(route.pid) is not None
        )
    native_enabled = os.environ.get(NATIVE_QUEUE_ENV_VAR) == NATIVE_QUEUE_ENV_VALUE or helper_queue
    if provider == "codex" and native_enabled:
        bound_binary = os.environ.get(NATIVE_QUEUE_BINARY_ENV_VAR)
        if bound_binary is not None:
            candidate = Path(bound_binary)
            try:
                binary = candidate.resolve(strict=True)
            except OSError as error:
                raise ChatError("Codex native queue is unavailable") from error
            native_queue = (
                binary,
                {
                    key: os.environ[key]
                    for key in (*COURIER_ENV_KEYS, "CODEX_HOME")
                    if key in os.environ
                },
                route.session_id,
            )
    if provider == "codex" and not helper_lineage:
        try:
            metadata_binary = ownership._courier_owner_binary(root, route)
            if (
                metadata_binary is not None
                and metadata_binary.is_file()
                and metadata_binary.name == "codex"
            ):
                consumer_kind = native_thread_consumer_kind(
                    binary=metadata_binary,
                    environment={
                        **dict(os.environ),
                        "CODEX_HOME": route.profile_root
                        or ownership.recipient_profile_root("codex"),
                    },
                    thread_id=route.session_id,
                    deadline=time.monotonic() + NATIVE_TITLE_TIMEOUT_SECONDS,
                )
        except (ChatError, OSError):
            consumer_kind = "unknown"
    if route.client is not None:
        consumer_kind = "interactive"
        native_queue = None
    daemon_ingress = None
    if provider == "codex" and not helper_lineage:
        try:
            daemon_binary = ownership._courier_owner_binary(root, route)
            if daemon_binary is not None:
                daemon_ingress = discover_daemon_ingress(daemon_binary, dict(os.environ), route)
                if daemon_ingress is not None:
                    # The daemon owns this thread. Its fallback is the local
                    # inbox; an embedded app-server cannot queue for that owner.
                    native_queue = None
        except (ChatError, OSError):
            pass
    courier = (
        CodexCourier(
            alias=route.logical_alias or route.alias,
            generation=route.generation,
            inbox=Inbox(root, route),
            native_queue=native_queue,
            native_helper=helper_lineage,
            provider=cast(Provider, provider),
            consumer_kind=consumer_kind,
        )
        if provider in {"codex", "devin", "agy"}
        else None
    )
    # One opaque incarnation per courier process, so a reader can tell a restarted
    # courier from the one that may have accepted an earlier event.
    incarnation = str(uuid4())
    bound = path.lstat()
    # Many listers probe health while a delivery holds the effect lock; the backlog
    # matches the broker listener so an ordinary burst queues rather than refuses.
    server.listen(COURIER_CONNECTION_LIMIT)
    server.settimeout(1.0)
    stopping = threading.Event()
    bootstrapped = threading.Event()
    # Each connection's whole service runs on one bounded worker seat, so a slow
    # provider call or a trickled frame never blocks the listener. The non-blocking
    # lock serializes effects: a second accept is rejected rather than queued.
    accept_lock = threading.Lock()
    admission = threading.BoundedSemaphore(COURIER_CONNECTION_LIMIT)
    workers = ThreadPoolExecutor(
        max_workers=COURIER_CONNECTION_LIMIT,
        thread_name_prefix="cross-agent-chat-conn",
    )
    refusal_budget = threading.BoundedSemaphore(COURIER_REFUSAL_WORKERS)
    refusals = ThreadPoolExecutor(
        max_workers=COURIER_REFUSAL_WORKERS,
        thread_name_prefix="cross-agent-chat-refusal",
    )

    def serve_connection(connection: socket.socket) -> None:
        nonlocal stop_deferred_reason
        try:
            with connection:
                connection.settimeout(
                    wire.SOCKET_TIMEOUT_SECONDS
                    if bootstrapped.is_set()
                    else BOOTSTRAP_FRAME_TIMEOUT_SECONDS
                )
                try:
                    raw = json.loads(wire.read_frame(connection))
                except (OSError, UnicodeDecodeError, json.JSONDecodeError, ChatError):
                    return
                if not isinstance(raw, dict):
                    return
                request = cast(dict[str, object], raw)
                if (
                    request.get("schema_version") != SCHEMA_VERSION
                    or request.get("generation") != route.generation
                ):
                    return
                operation = request.get("operation")
                if operation == "bootstrap":
                    try:
                        wire.emit_frame(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "BOOTSTRAPPED",
                                "generation": route.generation,
                            },
                        )
                    except OSError:
                        return
                    # Publish readiness only after its acknowledgement was delivered, so a failed
                    # emit never leaves the courier admitting effects. Shutdown publishes in the
                    # opposite order for the same reason.
                    bootstrapped.set()
                elif operation == "inspect":
                    if not bootstrapped.is_set():
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "UNAVAILABLE",
                                "generation": route.generation,
                            },
                        )
                    else:
                        event_id = request.get("event_id")
                        try:
                            if not isinstance(event_id, str):
                                raise ChatError("event id")
                            identifier = valid_uuid(event_id, "event id")
                        except ChatError:
                            return
                        # Read-only: inspect never enqueues, wakes, acknowledges, or reorders.
                        observation = (
                            courier.inspect(identifier)
                            if courier is not None
                            else {"event_state": "no_courier_queue"}
                        )
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "INSPECTED",
                                "generation": route.generation,
                                "courier_version": __version__,
                                "courier_incarnation": incarnation,
                                **(
                                    {"reason": stop_deferred_reason}
                                    if stop_deferred_reason is not None
                                    else {}
                                ),
                                **observation,
                            },
                        )
                elif operation == "health":
                    if not bootstrapped.is_set():
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "UNAVAILABLE",
                                "generation": route.generation,
                            },
                        )
                    else:
                        health = courier_health(
                            root,
                            route,
                            courier,
                            daemon_ingress=daemon_ingress,
                            consumer_kind=(
                                courier.consumer_kind if courier is not None else consumer_kind
                            ),
                        )
                        if request.get("include_direct_delivery_mode") is True:
                            health["direct_delivery_mode"] = _delivery_mode(route, courier)
                        wire.emit_frame_safely(connection, health)
                elif operation == "defer_stop":
                    reason = request.get("reason")
                    if route.provider != "codex" or not isinstance(reason, str) or not reason:
                        return
                    stop_deferred_reason = reason
                    wire.emit_frame_safely(
                        connection,
                        {
                            "schema_version": SCHEMA_VERSION,
                            "status": "STOP_DEFERRED",
                            "generation": route.generation,
                            "reason": reason,
                        },
                    )
                elif operation == "reject_exec_pending":
                    if route.provider != "codex" or courier is None:
                        return
                    if request.get("consumer_kind") != "exec":
                        return
                    if not courier.update_consumer_kind("exec"):
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "EXEC_KIND_CONFLICT",
                                "generation": route.generation,
                            },
                        )
                        return
                    rejected, unknown = courier.reject_pending()
                    _mark_exec_stop_events(root, rejected, "PRE_EFFECT_REJECTED")
                    _mark_exec_stop_events(root, unknown, "UNKNOWN_DELIVERY")
                    wire.emit_frame_safely(
                        connection,
                        {
                            "schema_version": SCHEMA_VERSION,
                            "status": "EXEC_PENDING_REJECTED",
                            "generation": route.generation,
                            "event_ids": rejected,
                            "unknown_event_ids": unknown,
                            "reason": COURIER_EXEC_PENDING_REFUSAL_REASON,
                        },
                    )
                elif operation == "shutdown":
                    # Publish the stop before acknowledging it: admission rechecks this flag, so no
                    # caller that saw STOPPED can race a worker into starting a new effect. If the
                    # emit fails, the stop still stands, which is the safe direction.
                    stopping.set()
                    wire.emit_frame_safely(connection, {"schema_version": 1, "status": "STOPPED"})
                elif operation == "accept":
                    event_id = request.get("event_id")
                    message = request.get("message")
                    if not isinstance(event_id, str) or not isinstance(message, str):
                        return
                    if not bootstrapped.is_set():
                        try:
                            identifier = valid_uuid(event_id, "event id")
                        except ChatError:
                            return
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "event_id": identifier,
                                "status": "PRE_EFFECT_REJECTED",
                                "provider": route.provider,
                                "error": "session courier is still bootstrapping",
                            },
                        )
                    elif accept_lock.acquire(blocking=False):
                        try:
                            # Recheck at admission: shutdown sets `stopping` before acknowledging,
                            # so a seated frame cannot start an effect once STOPPED is visible. Only
                            # local registry state is read under the lock.
                            if stopping.is_set() or not ownership._route_current(root, route):
                                try:
                                    identifier = valid_uuid(event_id, "event id")
                                except ChatError:
                                    return
                                wire.emit_frame_safely(
                                    connection,
                                    {
                                        "schema_version": SCHEMA_VERSION,
                                        "event_id": identifier,
                                        "status": "PRE_EFFECT_REJECTED",
                                        "provider": route.provider,
                                        "error": COURIER_STOPPED_PRE_EFFECT_REASON,
                                    },
                                )
                            else:
                                if daemon_ingress is None and consumer_kind is None:
                                    response = courier_accept(route, courier, event_id, message)
                                else:
                                    response = courier_accept(
                                        route,
                                        courier,
                                        event_id,
                                        message,
                                        daemon_ingress=daemon_ingress,
                                        consumer_kind=consumer_kind,
                                    )
                                # Record the receipt before answering: a caller whose read fails
                                # after the provider hand-off needs it to settle the event later.
                                _record_transport_receipt(root, route, response)
                                wire.emit_frame_safely(connection, response)
                                if (
                                    response.get("status") == "TRANSPORT_ACCEPTED"
                                    and courier is not None
                                    and courier.inbox is not None
                                    and iterm2_bridge.pane_identity(root, route)
                                ):
                                    native_wake = (
                                        daemon_ingress is not None and daemon_ingress.available
                                    ) or (
                                        provider in {"agy", "devin"}
                                        and devin.acp_host_observed(root, route)
                                    )
                                    iterm2_bridge.wake_if_parked(
                                        root, route, native_wake=native_wake
                                    )
                        finally:
                            accept_lock.release()
                    else:
                        try:
                            identifier = valid_uuid(event_id, "event id")
                        except ChatError:
                            return
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "event_id": identifier,
                                "status": "PRE_EFFECT_REJECTED",
                                "provider": route.provider,
                                "error": COURIER_BUSY_PRE_EFFECT_REASON,
                            },
                        )
                elif operation == "native_dispatch":
                    event_id = request.get("event_id")
                    if (
                        route.provider != "codex"
                        or courier is None
                        or not isinstance(event_id, str)
                    ):
                        return
                    try:
                        message = courier.native_dispatch_message(event_id)
                    except ChatError as error:
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "UNAVAILABLE",
                                "generation": route.generation,
                                "error": str(error),
                            },
                        )
                    else:
                        wire.emit_frame_safely(
                            connection,
                            {
                                "schema_version": SCHEMA_VERSION,
                                "status": "NATIVE_DISPATCH",
                                "generation": route.generation,
                                "event_id": event_id,
                                "message": message,
                            },
                        )
                elif operation == "native_dispatch_ack":
                    event_id = request.get("event_id")
                    if (
                        route.provider != "codex"
                        or courier is None
                        or not isinstance(event_id, str)
                    ):
                        return
                    try:
                        courier.acknowledge([event_id])
                    except ChatError:
                        return
                    wire.emit_frame_safely(
                        connection,
                        {
                            "schema_version": SCHEMA_VERSION,
                            "status": "NATIVE_DISPATCH_ACKED",
                            "generation": route.generation,
                            "event_id": event_id,
                        },
                    )
                elif operation == "peek":
                    if courier is None:
                        return
                    wire.emit_frame_safely(
                        connection,
                        {
                            "schema_version": 1,
                            "status": "PEEKED",
                            "generation": route.generation,
                            "messages": courier.peek(),
                        },
                    )
                elif operation == "ack":
                    if courier is None:
                        return
                    identifiers = request.get("event_ids")
                    if not isinstance(identifiers, list) or not all(
                        isinstance(item, str) for item in identifiers
                    ):
                        return
                    try:
                        typed_ids = [cast(str, item) for item in identifiers]
                        courier.acknowledge(typed_ids)
                        wire.emit_frame_safely(
                            connection,
                            {"schema_version": 1, "status": "ACKNOWLEDGED", "event_ids": typed_ids},
                        )
                    except ChatError:
                        return
        finally:
            admission.release()

    def refuse_connection(connection: socket.socket) -> None:
        """Give one overflowed connection the busy answer, then close.

        A complete accept frame gets the same no-effect busy answer an occupied worker
        gives, so it stays safe to retry. Any other request closes without a response;
        the bounded read keeps a trickled frame from holding this seat.
        """
        try:
            with connection:
                connection.settimeout(COURIER_REFUSAL_FRAME_SECONDS)
                try:
                    raw = json.loads(wire.read_frame(connection))
                except (OSError, UnicodeDecodeError, json.JSONDecodeError, ChatError):
                    return
                if not isinstance(raw, dict):
                    return
                request = cast(dict[str, object], raw)
                event_id = request.get("event_id")
                if (
                    request.get("schema_version") != SCHEMA_VERSION
                    or request.get("generation") != route.generation
                    or request.get("operation") != "accept"
                    or not isinstance(event_id, str)
                    or not isinstance(request.get("message"), str)
                ):
                    return
                try:
                    identifier = valid_uuid(event_id, "event id")
                except ChatError:
                    return
                wire.emit_frame_safely(
                    connection,
                    {
                        "schema_version": SCHEMA_VERSION,
                        "event_id": identifier,
                        "status": "PRE_EFFECT_REJECTED",
                        "provider": route.provider,
                        "error": COURIER_BUSY_PRE_EFFECT_REASON,
                    },
                )
        finally:
            refusal_budget.release()

    try:
        while not stopping.is_set() and ownership._route_current(root, route):
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            if admission.acquire(blocking=False):
                try:
                    workers.submit(serve_connection, connection)
                except BaseException:
                    admission.release()
                    raise
            elif refusal_budget.acquire(blocking=False):
                try:
                    refusals.submit(refuse_connection, connection)
                except BaseException:
                    refusal_budget.release()
                    raise
            else:
                # No serving or refusal seat: the connection closes before a
                # request byte is read, so no effect is possible.
                connection.close()
    finally:
        workers.shutdown(wait=True)
        refusals.shutdown(wait=True)
        if courier is not None:
            if courier.consumer_kind == "exec" and Registry(root).current(route):
                rejected, unknown = courier.reject_pending()
                _mark_exec_stop_events(root, rejected, "PRE_EFFECT_REJECTED")
                _mark_exec_stop_events(root, unknown, "UNKNOWN_DELIVERY")
            courier.clear()
        server.close()
        try:
            current = path.lstat()
            if (current.st_dev, current.st_ino) == (bound.st_dev, bound.st_ino):
                path.unlink()
        except FileNotFoundError:
            pass
        os.close(lock_descriptor)


def shutdown_couriers(root: Path) -> None:
    """Stop every exact live courier owned by one runtime state root."""
    for route in Registry(root).routes():
        if not route.process_is_live():
            continue
        path = wire.socket_path(root, route)
        if not path.exists():
            continue
        response = wire.request_socket(
            path,
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "shutdown",
                "generation": route.generation,
            },
            timeout=ACCEPT_TIMEOUT_SECONDS + 1.0,
        )
        if response != {"schema_version": SCHEMA_VERSION, "status": "STOPPED"}:
            raise ChatError("courier shutdown failed")


def _mark_exec_stop_events(root: Path, event_ids: list[str], status: IntentStatus) -> None:
    for event_id in event_ids:
        with suppress(ChatError, OSError):
            IntentStore(root).mark(event_id, status)
