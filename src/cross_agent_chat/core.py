"""Exact route identity and content-free delivery state."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import hashlib
import json
import os
import re
import stat
import sys
import tempfile
import time
import unicodedata
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Literal, NoReturn, cast
from uuid import UUID, uuid4

Provider = Literal["claude", "codex", "devin", "agy"]
IntentStatus = Literal[
    "PENDING",
    "REMOTE_AUTHORIZED",
    "PRE_EFFECT_REJECTED",
    "TRANSPORT_ACCEPTED",
    "UNKNOWN_DELIVERY",
    "RESOLVED_BY_OWNER",
]

SCHEMA_VERSION: Final = 1
MAX_MESSAGE_BYTES: Final = 16 * 1024
CODEX_ALIAS_DIGEST_LENGTH: Final = 12
MAX_NAME_CODEPOINTS: Final = 128
MAX_ALIAS_CODEPOINTS: Final = 128
SAFE_DEVICE_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]{0,62}\Z")
UUID_RE: Final = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")
OWNER_ANCHOR_RE: Final = re.compile(
    r"owner-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.json\Z"
)
DEVIN_SESSION_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{7,127}\Z")
# Devin documents this as an opaque session id. Keep a bounded, path-safe
# representation so hooks can bind it without assuming UUIDs or exposing it.


class ChatError(RuntimeError):
    """A deterministic Cross Agent Chat rejection."""


class AliasInUse(ChatError):
    """A live replacement already owns the name inherited by a late hook."""


class UnknownDeliveryError(ChatError):
    """The transport may have produced an external effect."""


def fail(message: str) -> NoReturn:
    raise ChatError(message)


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def valid_uuid(value: str, field: str) -> str:
    if UUID_RE.fullmatch(value) is None:
        fail(f"{field} is invalid")
    try:
        parsed = UUID(value)
    except ValueError as error:
        raise ChatError(f"{field} is invalid") from error
    if str(parsed) != value:
        fail(f"{field} is invalid")
    return value


def valid_session_id(provider: str, value: str, field: str = "session id") -> str:
    if provider == "devin":
        if DEVIN_SESSION_RE.fullmatch(value) is None:
            fail(f"{field} is invalid")
        return value
    return valid_uuid(value, field)


def valid_device(value: str) -> str:
    if SAFE_DEVICE_RE.fullmatch(value) is None:
        fail("device name is invalid")
    return value


def logical_alias(value: str) -> str:
    # No path separators, reserved token prefixes or session-key lookalikes.
    if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}", value) is None or value.lower().startswith(
        "cac2."
    ):
        fail("logical alias is invalid")
    return value.lower()


def valid_name(value: str, field: str) -> str:
    if not value or len(value) > MAX_NAME_CODEPOINTS:
        fail(f"{field} is invalid")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        fail(f"{field} is invalid")
    if any(unicodedata.category(character).startswith(("C", "Zl", "Zp")) for character in value):
        fail(f"{field} is invalid")
    return value


def canonical_cwd(value: str) -> str:
    path = Path(value)
    if not path.is_absolute():
        fail("working directory must be absolute")
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise ChatError("working directory is unavailable") from error
    if not resolved.is_dir() or len(str(resolved)) > 512:
        fail("working directory is invalid")
    return str(resolved)


def stored_cwd(value: str) -> str:
    """Validate a persisted route path without requiring its workspace to survive."""
    path = Path(value)
    if (
        not path.is_absolute()
        or len(value) > 512
        or "\x00" in value
        or os.path.normpath(value) != value
    ):
        fail("working directory is invalid")
    return value


def session_key(provider: Provider, session_id: str) -> str:
    valid_session_id(provider, session_id)
    return hashlib.sha256(f"{provider}:{session_id}".encode()).hexdigest()


def friendly_alias(provider: Provider, device: str, project: str, session_id: str) -> str:
    prefix = f"{provider}@{valid_device(device)}:"
    suffix = (
        f":{session_key(provider, session_id)[:CODEX_ALIAS_DIGEST_LENGTH]}"
        if provider == "codex"
        else ""
    )
    exact_project = valid_name(project, "project")
    available = MAX_ALIAS_CODEPOINTS - len(prefix) - len(suffix)
    if available <= 0:
        fail("route alias is invalid")
    if len(exact_project) > available:
        digest = hashlib.sha256(exact_project.encode()).hexdigest()[:CODEX_ALIAS_DIGEST_LENGTH]
        marker = f"~{digest}"
        exact_project = exact_project[: available - len(marker)] + marker
    alias = f"{prefix}{exact_project}{suffix}"
    if len(alias) > MAX_ALIAS_CODEPOINTS:
        fail("route alias is invalid")
    return alias


def bounded_message(message: str) -> str:
    try:
        encoded = message.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ChatError("message is invalid") from error
    if not message:
        fail("message must not be empty")
    if "\x00" in message or len(encoded) > MAX_MESSAGE_BYTES:
        fail("message exceeds the 16 KiB limit")
    # Leave room for provenance and protocol fields within the 64 KiB frame,
    # including control characters that expand to six bytes in JSON.
    if len(json.dumps(message, ensure_ascii=False).encode()) > 2 * MAX_MESSAGE_BYTES + 2:
        fail("message exceeds the encoded frame budget")
    return message


# A send is bounded by OPERATION_TIMEOUT_SECONDS, so a PENDING or REMOTE_AUTHORIZED
# row older than this (plus margin for clock skew and a slow write) is probably an
# orphan. Age is a heuristic: a resumed host can still record a result, which then
# replaces any owner disposition.
ABANDONED_INTENT_SECONDS: Final = 600.0

# Rows with a known result older than this move from the hot file to the dated
# archive. Archived ids stay uniquely owned, unresolved rows never move, and a
# late outcome can still update an archived row in place.
INTENT_ARCHIVE_AGE_SECONDS: Final = 7.0 * 86400.0
# Compaction piggybacks on intents-lock mutations, so it only ever runs under
# the lock; the floors keep tiny stores from paying archive bookkeeping at all.
INTENT_COMPACTION_MIN_ROWS: Final = 2048
INTENT_COMPACTION_MIN_ARCHIVED: Final = 256
_INTENT_TERMINAL_STATUSES: Final = frozenset(
    {"TRANSPORT_ACCEPTED", "PRE_EFFECT_REJECTED", "RESOLVED_BY_OWNER"}
)
# A receipt only matters while its event's result is unknown. Receipts are pruned
# with intent compaction at this horizon, well past the archive horizon, so a late
# reader can still find the transport's proof.
RECEIPT_RETENTION_SECONDS: Final = 90.0 * 86400.0


def intent_age_seconds(timestamp: str) -> float:
    """Return how long ago an intent row was written, in seconds."""
    return (datetime.now(UTC) - _parse_timestamp(timestamp)).total_seconds()


def _parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise ChatError("route timestamp is invalid") from error
    if parsed.tzinfo is None:
        fail("route timestamp is invalid")
    return parsed.astimezone(UTC)


_PROC_PIDTBSDINFO: Final = 3
_PROC_BSDINFO_SIZE: Final = 136


@dataclass(frozen=True, slots=True)
class ProcessFacts:
    ppid: int
    start_seconds: int
    start_microseconds: int


def process_facts(pid: int) -> ProcessFacts | None:
    """Return the parent and BSD birth time of one live same-uid process."""

    if isinstance(pid, bool) or pid <= 0:
        return None
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    info = ctypes.create_string_buffer(_PROC_BSDINFO_SIZE)
    if libproc.proc_pidinfo(pid, _PROC_PIDTBSDINFO, 0, info, len(info)) != _PROC_BSDINFO_SIZE:
        return None
    if int.from_bytes(info.raw[20:24], sys.byteorder) != os.getuid():
        return None
    return ProcessFacts(
        ppid=int.from_bytes(info.raw[16:20], sys.byteorder),
        start_seconds=int.from_bytes(info.raw[120:128], sys.byteorder),
        start_microseconds=int.from_bytes(info.raw[128:136], sys.byteorder),
    )


def process_birth(pid: int) -> tuple[int, int] | None:
    """The BSD birth time of a live process; None when it is gone or a zombie.

    A zombie still answers ``kill(pid, 0)`` but has no BSD info (ESRCH). Raises
    OSError when the system will not say, for example under a sandbox denial.
    """
    if isinstance(pid, bool) or pid <= 0:
        return None
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    info = ctypes.create_string_buffer(_PROC_BSDINFO_SIZE)
    ctypes.set_errno(0)
    if libproc.proc_pidinfo(pid, _PROC_PIDTBSDINFO, 0, info, len(info)) != _PROC_BSDINFO_SIZE:
        error = ctypes.get_errno()
        if error == errno.ESRCH:
            return None
        raise OSError(error, "process information is unavailable")
    return (
        int.from_bytes(info.raw[120:128], sys.byteorder),
        int.from_bytes(info.raw[128:136], sys.byteorder),
    )


@dataclass(frozen=True, slots=True)
class CodexClient:
    """The per-terminal client of a shared daemon. A PID alone is reusable."""

    pid: int
    start_seconds: int
    start_microseconds: int
    socket_path: str
    launcher_pid: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.socket_path, str)
            or not Path(self.socket_path).is_absolute()
            or ".." in Path(self.socket_path).parts
            or "\x00" in self.socket_path
        ):
            fail("invalid Codex client socket")
        if (
            any(
                type(v) is not int
                for v in (self.pid, self.start_seconds, self.start_microseconds, self.launcher_pid)
            )
            or self.pid <= 0
            or self.launcher_pid <= 1
            or self.start_seconds <= 0
            or not 0 <= self.start_microseconds < 1_000_000
        ):
            fail("invalid Codex client identity")

    def alive(self) -> bool:
        try:
            facts = process_facts(self.pid)
        except OSError:
            return False
        return facts == ProcessFacts(self.launcher_pid, self.start_seconds, self.start_microseconds)

    def current(self, thread_id: str) -> bool:
        if not self.alive():
            return False
        endpoint = Path(self.socket_path)
        try:
            directory, sock = endpoint.parent.lstat(), endpoint.lstat()
            if (
                not stat.S_ISDIR(directory.st_mode)
                or directory.st_uid != os.getuid()
                or stat.S_IMODE(directory.st_mode) != 0o700
                or not stat.S_ISSOCK(sock.st_mode)
                or sock.st_uid != os.getuid()
            ):
                return False
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(endpoint.with_name("cac-selection"), flags), "rb") as selection:
                mark = os.fstat(selection.fileno())
                return (
                    stat.S_ISREG(mark.st_mode)
                    and mark.st_uid == os.getuid()
                    and stat.S_IMODE(mark.st_mode) == 0o600
                    and selection.read(38) == (thread_id + "\n").encode("ascii")
                )
        except OSError:
            return False


@dataclass(frozen=True, slots=True)
class Route:
    """One generation of one live provider process."""

    schema_version: int
    provider: Provider
    session_id: str
    device: str
    cwd: str
    project: str
    alias: str
    generation: str
    pid: int
    last_seen: str
    owner_identity: str | None = None
    profile_root: str | None = None

    logical_alias: str | None = None
    client: CodexClient | None = None
    # The owner's birth time, so a recycled pid does not keep the route alive.
    # Stored only in alias bindings; routes registered before 0.6.6 have none.
    process_start: tuple[int, int] | None = dataclass_field(default=None, compare=False)

    def __post_init__(self) -> None:
        if self.client is not None and (self.provider != "codex" or not self.logical_alias):
            fail("a client binding requires a Codex logical alias")
        if self.process_start is not None and (
            not isinstance(self.process_start, tuple)
            or len(self.process_start) != 2
            or any(type(value) is not int for value in self.process_start)
            or self.process_start[0] <= 0
            or not 0 <= self.process_start[1] < 1_000_000
        ):
            fail("route process start is invalid")
        if (
            self.logical_alias is not None
            and logical_alias(self.logical_alias) != self.logical_alias
        ):
            fail("logical alias is not canonical")
        if self.schema_version != SCHEMA_VERSION:
            fail("route schema is unsupported")
        if self.provider not in {"claude", "codex", "devin", "agy"}:
            fail("route provider is invalid")
        valid_session_id(self.provider, self.session_id)
        valid_uuid(self.generation, "route generation")
        valid_device(self.device)
        if stored_cwd(self.cwd) != self.cwd:
            fail("route working directory is not canonical")
        valid_name(self.project, "project")
        expected = friendly_alias(self.provider, self.device, self.project, self.session_id)
        if self.alias != expected:
            fail("route alias conflicts with its identity")
        if isinstance(self.pid, bool) or self.pid <= 0:
            fail("route process is invalid")
        _parse_timestamp(self.last_seen)
        if (
            self.owner_identity is not None
            and re.fullmatch(r"[0-9a-f]{64}", self.owner_identity) is None
        ):
            fail("route owner identity is invalid")
        if self.profile_root is not None:
            stored_cwd(self.profile_root)
            if self.owner_identity is None:
                fail("route profile has no owner identity")

    @classmethod
    def create(
        cls,
        *,
        provider: str,
        session_id: str,
        device: str,
        cwd: str,
        pid: int,
        generation: str | None = None,
        alias: str | None = None,
        owner_identity: str | None = None,
        profile_root: str | None = None,
    ) -> Route:
        if provider not in {"claude", "codex", "devin", "agy"}:
            fail("route provider is invalid")
        typed_provider = cast(Provider, provider)
        canonical = canonical_cwd(cwd)
        project = valid_name(Path(canonical).name or canonical, "project")
        return cls(
            schema_version=SCHEMA_VERSION,
            provider=typed_provider,
            session_id=valid_session_id(typed_provider, session_id),
            device=valid_device(device),
            cwd=canonical,
            project=project,
            alias=friendly_alias(typed_provider, device, project, session_id),
            generation=str(uuid4())
            if generation is None
            else valid_uuid(generation, "route generation"),
            pid=pid,
            last_seen=utc_now(),
            owner_identity=owner_identity,
            profile_root=profile_root,
            logical_alias=logical_alias(alias) if alias else None,
        )

    @classmethod
    def from_object(cls, raw: object) -> Route:
        fields = {
            "schema_version",
            "provider",
            "session_id",
            "device",
            "cwd",
            "project",
            "alias",
            "generation",
            "pid",
            "last_seen",
        }
        if not isinstance(raw, dict) or (
            (set(raw) - {"logical_alias"})
            not in (
                fields,
                fields | {"owner_identity"},
                fields | {"owner_identity", "profile_root"},
            )
        ):
            fail("route schema is unsupported")
        values = cast(dict[str, object], raw)
        if (
            not isinstance(values["schema_version"], int)
            or isinstance(values["schema_version"], bool)
            or values["provider"] not in {"claude", "codex", "devin", "agy"}
            or not all(
                isinstance(values[key], str)
                for key in (
                    "session_id",
                    "device",
                    "cwd",
                    "project",
                    "alias",
                    "generation",
                    "last_seen",
                )
            )
            or not isinstance(values["pid"], int)
            or isinstance(values["pid"], bool)
            or ("logical_alias" in values and not isinstance(values["logical_alias"], str))
            or ("owner_identity" in values and not isinstance(values["owner_identity"], str))
            or ("profile_root" in values and not isinstance(values["profile_root"], str))
        ):
            fail("route schema is unsupported")
        return cls(
            schema_version=values["schema_version"],
            provider=values["provider"],
            session_id=cast(str, values["session_id"]),
            device=cast(str, values["device"]),
            cwd=cast(str, values["cwd"]),
            project=cast(str, values["project"]),
            alias=cast(str, values["alias"]),
            generation=cast(str, values["generation"]),
            pid=values["pid"],
            last_seen=cast(str, values["last_seen"]),
            owner_identity=cast(str | None, values.get("owner_identity")),
            profile_root=cast(str | None, values.get("profile_root")),
            logical_alias=cast(str | None, values.get("logical_alias")),
        )

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            "schema_version": self.schema_version,
            "provider": self.provider,
            "session_id": self.session_id,
            "device": self.device,
            "cwd": self.cwd,
            "project": self.project,
            "alias": self.alias,
            "generation": self.generation,
            "pid": self.pid,
            "last_seen": self.last_seen,
        }
        if self.logical_alias is not None:
            result["logical_alias"] = self.logical_alias
        if self.owner_identity is not None:
            result["owner_identity"] = self.owner_identity
        if self.profile_root is not None:
            result["profile_root"] = self.profile_root
        return result

    def stamped(self) -> Route:
        """This route with its owner's current birth time, when the system reports one."""
        try:
            birth = process_birth(self.pid)
        except OSError:
            return self
        return self if birth is None else replace(self, process_start=birth)

    def process_is_live(self) -> bool:
        try:
            if self.client is not None and not self.client.current(self.session_id):
                return False
            os.kill(self.pid, 0)
        except ProcessLookupError:
            return False
        except OSError:
            return True
        try:
            birth = process_birth(self.pid)
        except OSError:
            return True
        return birth is not None and self.process_start in (None, birth)

    def cwd_is_available(self) -> bool:
        try:
            return canonical_cwd(self.cwd) == self.cwd
        except ChatError:
            return False


def owner_anchor_path(root: Path, generation: str) -> Path:
    """Return the private sidecar binding one route generation to its image."""
    return root / f"owner-{valid_uuid(generation, 'route generation')}.json"


def ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    metadata = path.stat()
    if (
        not stat.S_ISDIR(metadata.st_mode)
        or metadata.st_uid != os.getuid()
        or stat.S_IMODE(metadata.st_mode) != 0o700
    ):
        fail(f"private directory is unsafe: {path}")


def require_private_file(path: Path) -> None:
    metadata = path.lstat()
    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_uid != os.getuid()
        or stat.S_IMODE(metadata.st_mode) != 0o600
    ):
        fail(f"private file is unsafe: {path}")


def atomic_json(path: Path, value: object) -> None:
    atomic_bytes(path, (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode())


def atomic_bytes(path: Path, payload: bytes) -> None:
    ensure_private_dir(path.parent)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary.exists():
            temporary.unlink()


@contextmanager
def state_lock(root: Path, name: str) -> Iterator[None]:
    ensure_private_dir(root)
    lock_path = root / f".{name}.lock"
    descriptor = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        os.fchmod(handle.fileno(), 0o600)
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield


def registration_lock(root: Path, key: str) -> AbstractContextManager[None]:
    """Serialize one session's registration on one of 256 shared lock files.

    A lock file can never be removed safely while another process may be opening it,
    so a file per session would accumulate forever.
    """
    return state_lock(root, f"register-{key[:2]}")


def remove_retired_locks(root: Path) -> None:
    """Delete the per-session registration locks that releases before 0.6.8 left behind."""
    for path in root.glob(".register-*.lock"):
        if re.fullmatch(r"\.register-[0-9a-f]{64}\.lock", path.name) is None:
            continue
        with suppress(OSError), path.open("w") as handle:
            # A hook of the old release may still hold it; the next update removes it.
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            path.unlink()


class KnownBrokers:
    """Tailnet nodes that have ever answered as a Cross Agent Chat Mac.

    A device that does not answer is ignored when choosing a recipient by name only
    if it never ran Cross Agent Chat. One that did may be restarting and could hold a
    session with the same name, so it keeps discovery incomplete.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self.path = root / "known-brokers.json"

    def nodes(self) -> set[str]:
        if not self.path.exists():
            return set()
        require_private_file(self.path)
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise ChatError("known broker list is invalid") from error
        if not isinstance(raw, list) or not all(isinstance(node, str) for node in raw):
            raise ChatError("known broker list is invalid")
        return set(raw)

    def add(self, nodes: set[str]) -> None:
        if nodes <= self.nodes():
            return
        with state_lock(self.root, "known-brokers"):
            atomic_json(self.path, sorted(self.nodes() | nodes))


class Registry:
    """Atomic, private route metadata. It never stores message bodies."""

    def __init__(self, root: Path) -> None:
        self.root = root
        ensure_private_dir(root)
        self.path = root / "routes.json"
        self.devin_path = root / "devin-routes.json"

    def routes(self) -> list[Route]:
        routes = self._read(self.path, expected_provider="legacy")
        routes.extend(self._read(self.devin_path, expected_provider="devin"))
        routes.extend(self._read(self.root / "agy-routes.json", expected_provider="agy"))
        for path in (self.root / "aliases").glob("*.json"):
            route, active = self._binding(path)
            if active:
                # During adoption an interrupted writer can leave the previous
                # unaliased record behind. The published binding is authoritative.
                routes = [
                    r
                    for r in routes
                    if r.logical_alias
                    or (r.provider, r.session_id) != (route.provider, route.session_id)
                ]
                routes.append(route)
        identities = {(item.provider, item.session_id) for item in routes}
        if len(identities) != len(routes):
            fail("route registry contains duplicate identities")
        return routes

    def _read(
        self, path: Path, *, expected_provider: Literal["legacy", "devin", "agy"]
    ) -> list[Route]:
        if not path.exists():
            return []
        require_private_file(path)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ChatError("route registry is invalid") from error
        if not isinstance(raw, list):
            fail("route registry schema is unsupported")
        routes = [Route.from_object(item) for item in raw]
        if expected_provider == "legacy" and any(
            item.provider not in {"claude", "codex"} for item in routes
        ):
            fail("legacy route registry contains unsupported provider")
        if expected_provider != "legacy" and any(
            item.provider != expected_provider for item in routes
        ):
            fail(f"{expected_provider.title()} route registry contains unsupported provider")
        return routes

    def _write(self, routes: list[Route]) -> None:
        # Each binding is the authoritative active/offline route; a rename changes
        # generation and binding together. Older processes keep reading their original
        # closed-schema route registries.
        active = {r.logical_alias: r for r in routes if r.logical_alias is not None}
        for path in (self.root / "aliases").glob("*.json"):
            prior, was_active = self._binding(path)
            if was_active and prior.logical_alias not in active:
                atomic_json(path, self._binding_data(prior, False))
        for alias, route in active.items():
            path = self.root / "aliases" / (alias + ".json")
            if not path.exists() or self._binding(path) != (route, True):
                atomic_json(path, self._binding_data(route, True))
        unaliased = [item for item in routes if not item.logical_alias]
        legacy = [item.to_dict() for item in unaliased if item.provider in {"claude", "codex"}]
        atomic_json(self.path, legacy)
        for provider, path in (("devin", self.devin_path), ("agy", self.root / "agy-routes.json")):
            records = [item.to_dict() for item in unaliased if item.provider == provider]
            if records:
                atomic_json(path, records)
            else:
                path.unlink(missing_ok=True)
        self._prune_owner_anchors(routes)

    def _prune_owner_anchors(self, retained: list[Route]) -> None:
        """Drop image anchors whose generation no registry entry still owns."""
        generations = {item.generation for item in retained}
        try:
            entries = list(self.root.iterdir())
        except OSError:
            return
        for entry in entries:
            match = OWNER_ANCHOR_RE.fullmatch(entry.name)
            if match is not None and match.group(1) not in generations:
                with suppress(OSError):
                    entry.unlink()

    def _publish_owner_anchor(self, route: Route, anchor: dict[str, object] | None) -> None:
        """Write an image anchor inside the routes lock, before the route.

        Sharing the critical section with _write keeps another session's compaction from
        pruning the anchor between its write and the route's publication.
        """
        if anchor is None:
            return
        with suppress(OSError, ChatError):
            atomic_json(owner_anchor_path(self.root, route.generation), anchor)

    @staticmethod
    def _binding_data(route: Route, active: bool) -> dict[str, object]:
        # Keep the older Route serialization readable during upgrades.
        binding: dict[str, object] = {"route": route.to_dict(), "active": active}
        if route.client is not None:
            client = route.client
            binding["client"] = [
                client.pid,
                client.start_seconds,
                client.start_microseconds,
                client.socket_path,
                client.launcher_pid,
            ]
        if route.process_start is not None:
            binding["process_start"] = list(route.process_start)
        return binding

    @staticmethod
    def _binding(path: Path) -> tuple[Route, bool]:
        require_private_file(path)
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
            route = Route.from_object(obj["route"])
            active = obj["active"]
            if "client" in obj:
                client = obj["client"]
                if not isinstance(client, list) or len(client) != 5:
                    fail("invalid Codex client identity")
                route = replace(route, client=CodexClient(*client))
            if "process_start" in obj:
                start = obj["process_start"]
                if not isinstance(start, list):
                    fail("invalid route process start")
                route = replace(route, process_start=tuple(start))
        except (ValueError, KeyError, TypeError) as error:
            raise ChatError("invalid logical alias binding") from error
        if route.logical_alias != path.stem or not isinstance(active, bool):
            fail("invalid logical alias binding")
        return route, active

    def live_alias_owner(self, name: str) -> Route | None:
        """The route currently holding an alias, if it is active and its process lives."""
        path = self.root / "aliases" / (logical_alias(name) + ".json")
        if not path.exists():
            return None
        route, active = self._binding(path)
        return route if active and route.process_is_live() else None

    def bound_alias(self, name: str) -> Route | None:
        path = self.root / "aliases" / (logical_alias(name) + ".json")
        return self._binding(path)[0] if path.exists() else None

    def _publish(
        self, existing: list[Route], route: Route, anchor: dict[str, object] | None
    ) -> None:
        if route.logical_alias is not None:
            prior = self.bound_alias(route.logical_alias)
            if (
                prior is not None
                and prior.client is not None
                and prior.client != route.client
                and prior.client.alive()
            ):
                raise AliasInUse("the alias still belongs to another live Codex client")
        if route.client is not None:
            if not route.client.current(route.session_id):
                fail("Codex client exited before binding")
            # A route first registered by its ordinary SessionStart hook may
            # already hold unread mail at the session key. Keep it drainable.
            prior_inbox = Inbox(self.root, replace(route, logical_alias=None, client=None))
            if prior_inbox.has_unread_locked():
                fail("the original Codex inbox must drain before assigning its alias")
        for item in existing:
            same_alias = (
                route.logical_alias is not None and route.logical_alias == item.logical_alias
            )
            same_thread = (item.provider, item.session_id) == (route.provider, route.session_id)
            if route.client is not None and item.client == route.client and not same_alias:
                raise AliasInUse("the Codex client already owns a different alias")
            if not (same_alias or same_thread) or not (item.client or route.client):
                continue
            if item.client == route.client and same_alias and item.pid == route.pid:
                continue
            adopts_ordinary_hook = (
                item.client is None
                and same_thread
                and item.pid == route.pid
                and (not item.logical_alias or same_alias)
                and item.owner_identity == route.owner_identity
                and item.profile_root == route.profile_root
            )
            if item.process_is_live() and not adopts_ordinary_hook:
                raise AliasInUse("the Codex thread or alias already belongs to a live session")
        retained = [
            item
            for item in existing
            if (item.provider, item.session_id) != (route.provider, route.session_id)
            and (route.logical_alias is None or route.logical_alias != item.logical_alias)
        ]
        self._publish_owner_anchor(route, anchor)
        self._write([*retained, route])

    @staticmethod
    def _refuse_live_alias_holder(existing: list[Route], route: Route) -> None:
        """A route never takes an alias another live process holds.

        Whatever the claimant's provider or ancestry; callers run this under the
        routes lock, in the same step as the write.
        """
        if route.logical_alias and any(
            item.logical_alias == route.logical_alias
            and (item.pid, item.provider) != (route.pid, route.provider)
            and item.process_is_live()
            for item in existing
        ):
            raise AliasInUse("logical alias already belongs to a live process")

    def upsert(self, route: Route, *, anchor: dict[str, object] | None = None) -> None:
        with state_lock(self.root, "routes"):
            existing = self.routes()
            self._refuse_live_alias_holder(existing, route)
            self._publish(existing, route, anchor)

    def upsert_or_reuse_live_owner(
        self, route: Route, *, anchor: dict[str, object] | None = None
    ) -> Route:
        """Preserve a live generation when an identical provider hook repeats."""
        with state_lock(self.root, "routes"):
            existing = self.routes()
            self._refuse_live_alias_holder(existing, route)
            matching = [
                item
                for item in existing
                if item.provider == route.provider
                and item.session_id == route.session_id
                and item.device == route.device
                and item.cwd == route.cwd
                and item.pid == route.pid
                and item.logical_alias == route.logical_alias
                and item.client == route.client
                and item.owner_identity is not None
                and item.owner_identity == route.owner_identity
            ]
            if len(matching) == 1:
                return matching[0]
            self._publish(existing, route, anchor)
            return route

    def remove(
        self, provider: Provider, session_id: str, pid: int, *, generation: str | None = None
    ) -> None:
        with state_lock(self.root, "routes"):
            existing = self.routes()
            retained = [
                item
                for item in existing
                if (item.provider, item.session_id, item.pid) != (provider, session_id, pid)
                or (generation is not None and item.generation != generation)
            ]
            self._write(retained)

    def current(self, route: Route) -> bool:
        return any(item == route for item in self.routes())

    def compact_dead(self) -> list[Route]:
        """Remove only routes whose provider process is definitively gone."""
        with state_lock(self.root, "routes"):
            existing = self.routes()
            retained = [item for item in existing if item.process_is_live()]
            if len(retained) != len(existing):
                self._write(retained)
            else:
                self._prune_owner_anchors(retained)
            return retained


class Inbox:
    """One local mailbox shared across generations, serialized with alias rebinding."""

    ttl_seconds = 7 * 24 * 3600

    def __init__(self, root: Path, route: Route) -> None:
        self.root = root
        self.route = route
        key = route.logical_alias or session_key(route.provider, route.session_id)
        self.path = root / "inbox" / (key + ".jsonl")

    def _read(self, *, prune: bool = True) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        require_private_file(self.path)
        try:
            rows = [json.loads(line) for line in self.path.read_text(encoding="utf-8").splitlines()]
            keep = [row for row in map(self._aged, rows) if row is not None]
        except (ValueError, KeyError, TypeError) as error:
            raise ChatError("local inbox is invalid") from error
        if prune and keep != rows:
            self._write(keep)
        return keep

    def _aged(self, row: dict[str, Any]) -> dict[str, Any] | None:
        """Drop an old row, but remember that an unread message expired undelivered."""
        age = time.time() - row["created"]
        if age < self.ttl_seconds:
            return row
        unread = "message" in row or "pinned_message" in row
        if (unread or row.get("expired")) and age < RECEIPT_RETENTION_SECONDS:
            return {
                "created": row["created"],
                "digest": row["digest"],
                "event_id": row["event_id"],
                "expired": True,
            }
        return None

    def has_unread_locked(self) -> bool:
        return any("message" in row for row in self._read())

    def _write(self, rows: list[dict[str, Any]]) -> None:
        atomic_bytes(self.path, "".join(json.dumps(row) + "\n" for row in rows).encode())

    def _owner(self, *, offline: bool = False) -> None:
        registry = Registry(self.root)
        if (
            self.route.logical_alias
            and registry.bound_alias(self.route.logical_alias) != self.route
        ):
            fail("logical alias has been rebound")
        if not (offline and self.route.logical_alias) and (
            not registry.current(self.route)
            or (self.route.client and not self.route.client.current(self.route.session_id))
        ):
            fail("inbox generation has changed")

    def prepare(self) -> None:
        with state_lock(self.root, "routes"):
            self._owner()
            if not self.path.exists():
                atomic_bytes(self.path, b"")

    def put(
        self, event_id: str, message: str, *, offline: bool = False, pinned: bool = False
    ) -> None:
        identifier = valid_uuid(event_id, "event id")
        body = bounded_message(message)
        digest = hashlib.sha256(body.encode()).hexdigest()
        with state_lock(self.root, "routes"):
            self._owner(offline=offline)
            rows = self._read()
            for row in rows:
                if row["event_id"] == identifier:
                    if row["digest"] != digest:
                        fail("inbox event conflicts with earlier content")
                    return
            if sum(self._body_key(row) is not None for row in rows) >= 32:
                fail("local inbox is full")
            row = {"created": time.time(), "digest": digest, "event_id": identifier}
            # Old hooks only consume "message". They must skip exact-session
            # mail even on rollback or while another session owns this alias.
            if pinned:
                row.update(generation=self.route.generation, pinned_message=body)
            else:
                row["message"] = body
            rows.append(row)
            self._write(rows)

    def _body_key(self, row: dict[str, Any]) -> str | None:
        if "pinned_message" in row:
            return "pinned_message" if row.get("generation") == self.route.generation else None
        return "message" if "message" in row else None

    def _messages(self, rows: list[dict[str, Any]]) -> list[dict[str, str]]:
        return [
            {"event_id": row["event_id"], "message": row[key]}
            for row in rows
            if (key := self._body_key(row)) is not None
        ]

    def peek(self) -> list[dict[str, str]]:
        with state_lock(self.root, "routes"):
            self._owner()
            return self._messages(self._read())

    def acknowledge(self, event_ids: list[str], *, rejected: bool = False) -> None:
        with state_lock(self.root, "routes"):
            self._owner()
            rows = self._read()
            picked = [row for row in rows if row["event_id"] in event_ids and "message" in row]
            if len(picked) != len(event_ids):
                fail("local inbox acknowledgement is stale")
            for row in picked:
                del row["message"]
                if rejected:
                    row["rejected"] = True
            self._write(rows)

    def inspect(self, event_id: str) -> dict[str, object]:
        with state_lock(self.root, "routes"):
            self._owner()
            rows = self._read(prune=False)
            pending = [row for row in rows if self._body_key(row) is not None]
            match = next((row for row in rows if row["event_id"] == event_id), None)
            return {
                "event_state": "unseen"
                if match is None
                or match.get("generation", self.route.generation) != self.route.generation
                else "expired"
                if match.get("expired")
                else "pending"
                if self._body_key(match) is not None
                else "pre_effect_rejected"
                if match.get("rejected")
                else "handed_off",
                "pending_count": len(pending),
                "oldest_pending_age_seconds": max(0.0, time.time() - pending[0]["created"])
                if pending
                else None,
            }

    def drain(self, emit: Callable[[list[dict[str, str]]], None]) -> bool:
        # Flush one bounded hook output before committing its body-free tombstone.
        # A dead hook can replay its event ID, but cannot lose an unread event.
        with state_lock(self.root, "routes"):
            self._owner()
            rows = self._read()
            messages = self._messages(rows)
            if not messages:
                return False
            emit(messages[:1])
            for row in rows:
                if row["event_id"] == messages[0]["event_id"]:
                    key = self._body_key(row)
                    assert key is not None
                    del row[key]
                    break
            self._write(rows)
            return True


@dataclass(frozen=True, slots=True)
class Intent:
    schema_version: int
    event_id: str
    source_key: str
    source_generation: str
    source_alias: str
    target_key: str
    target_generation: str
    payload_digest: str
    status: IntentStatus
    timestamp: str

    @classmethod
    def from_object(cls, raw: object) -> Intent:
        fields = {
            "schema_version",
            "event_id",
            "source_key",
            "source_generation",
            "source_alias",
            "target_key",
            "target_generation",
            "payload_digest",
            "status",
            "timestamp",
        }
        if not isinstance(raw, dict) or set(raw) != fields:
            fail("intent schema is unsupported")
        values = cast(dict[str, object], raw)
        allowed = {
            "PENDING",
            "REMOTE_AUTHORIZED",
            "PRE_EFFECT_REJECTED",
            "TRANSPORT_ACCEPTED",
            "UNKNOWN_DELIVERY",
            "RESOLVED_BY_OWNER",
        }
        if (
            values["schema_version"] != SCHEMA_VERSION
            or not all(
                isinstance(values[key], str)
                for key in (
                    "event_id",
                    "source_key",
                    "source_generation",
                    "source_alias",
                    "target_key",
                    "target_generation",
                    "payload_digest",
                    "status",
                    "timestamp",
                )
            )
            or values["status"] not in allowed
        ):
            fail("intent schema is unsupported")
        valid_uuid(cast(str, values["event_id"]), "event id")
        valid_uuid(cast(str, values["source_generation"]), "source generation")
        valid_uuid(cast(str, values["target_generation"]), "target generation")
        valid_name(cast(str, values["source_alias"]), "source alias")
        for field in ("source_key", "target_key", "payload_digest"):
            if re.fullmatch(r"[0-9a-f]{64}", cast(str, values[field])) is None:
                fail("intent schema is unsupported")
        _parse_timestamp(cast(str, values["timestamp"]))
        return cls(
            schema_version=SCHEMA_VERSION,
            event_id=cast(str, values["event_id"]),
            source_key=cast(str, values["source_key"]),
            source_generation=cast(str, values["source_generation"]),
            source_alias=cast(str, values["source_alias"]),
            target_key=cast(str, values["target_key"]),
            target_generation=cast(str, values["target_generation"]),
            payload_digest=cast(str, values["payload_digest"]),
            status=cast(IntentStatus, values["status"]),
            timestamp=cast(str, values["timestamp"]),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "source_key": self.source_key,
            "source_generation": self.source_generation,
            "source_alias": self.source_alias,
            "target_key": self.target_key,
            "target_generation": self.target_generation,
            "payload_digest": self.payload_digest,
            "status": self.status,
            "timestamp": self.timestamp,
        }


class IntentStore:
    """Durable delivery status without message content."""

    def __init__(self, root: Path) -> None:
        self.root = root
        ensure_private_dir(root)
        self.path = root / "intents.json"
        self.archive = root / "intents-archive"

    def intents(self) -> list[Intent]:
        return self._read_intents(self.path, "intent state")

    @staticmethod
    def _read_intents(path: Path, label: str) -> list[Intent]:
        if not path.exists():
            return []
        require_private_file(path)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ChatError(f"{label} is invalid") from error
        if not isinstance(raw, list):
            fail("intent schema is unsupported")
        intents = [Intent.from_object(item) for item in raw]
        if len({item.event_id for item in intents}) != len(intents):
            fail(f"{label} contains duplicate events")
        return intents

    def _archive_month_files(self) -> set[str]:
        """Months with a dated archive file on disk.

        An unreadable archive directory raises ChatError rather than answering empty.
        """
        try:
            entries = list(self.archive.iterdir())
        except FileNotFoundError:
            return set()
        except OSError as error:
            raise ChatError("intent archive is invalid") from error
        return {
            path.stem
            for path in entries
            if re.fullmatch(r"[0-9]{4}-[0-9]{2}\.json", path.name) is not None
        }

    def _archived_months(self) -> dict[str, str]:
        """The event-id -> archive month index.

        A missing index means "no archives" only when no dated month file exists. Month
        files without an index mean the index was lost (compaction writes it first), so
        lookups fail closed until compaction rebuilds it from the dated files.
        """
        path = self.archive / "ids.json"
        if not path.exists():
            if self._archive_month_files():
                fail("intent archive index is invalid")
            return {}
        require_private_file(path)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ChatError("intent archive index is invalid") from error
        months = raw.get("months") if isinstance(raw, dict) else None
        if (
            not isinstance(raw, dict)
            or raw.get("schema_version") != SCHEMA_VERSION
            or set(raw) != {"schema_version", "months"}
            or not isinstance(months, dict)
            or not all(
                isinstance(event_id, str)
                and UUID_RE.fullmatch(event_id) is not None
                and isinstance(month, str)
                and re.fullmatch(r"[0-9]{4}-[0-9]{2}", month) is not None
                for event_id, month in months.items()
            )
        ):
            fail("intent archive index is invalid")
        return cast(dict[str, str], months)

    def _read_archive(self, month: str) -> list[Intent]:
        return self._read_intents(self.archive / f"{month}.json", "intent archive")

    def archived(self, event_id: str) -> Intent | None:
        """Read one exact archived event without changing durable state."""
        identifier = valid_uuid(event_id, "event id")
        month = self._archived_months().get(identifier)
        if month is None:
            return None
        matches = [item for item in self._read_archive(month) if item.event_id == identifier]
        if len(matches) > 1:
            fail("intent archive contains duplicate events")
        return matches[0] if matches else None

    def lookup(self, event_id: str) -> Intent | None:
        """Read one exact event from active or archived state."""
        identifier = valid_uuid(event_id, "event id")
        matches = [item for item in self.intents() if item.event_id == identifier]
        if len(matches) > 1:
            fail("intent state contains duplicate events")
        if matches:
            return matches[0]
        return self.archived(identifier)

    def intent_for_source(
        self, *, event_id: str, source_key: str, source_generation: str
    ) -> Intent | None:
        """Read one exact source-owned event without changing durable state."""
        identifier = valid_uuid(event_id, "event id")
        valid_uuid(source_generation, "source generation")
        if re.fullmatch(r"[0-9a-f]{64}", source_key) is None:
            fail("source key is invalid")
        item = self.lookup(identifier)
        if (
            item is not None
            and item.source_key == source_key
            and item.source_generation == source_generation
        ):
            return item
        return None

    def begin(
        self,
        source: Route,
        target: Route,
        *,
        source_alias: str,
        payload_digest: str,
        event_id: str | None = None,
    ) -> str:
        return self.begin_identity(
            source_key=session_key(source.provider, source.session_id),
            source_generation=source.generation,
            source_alias=source_alias,
            target_key=session_key(target.provider, target.session_id),
            target_generation=target.generation,
            payload_digest=payload_digest,
            event_id=event_id,
        )

    def begin_identity(
        self,
        *,
        source_key: str,
        source_generation: str,
        source_alias: str,
        target_key: str,
        target_generation: str,
        payload_digest: str,
        event_id: str | None = None,
    ) -> str:
        identifier = str(uuid4()) if event_id is None else valid_uuid(event_id, "event id")
        if re.fullmatch(r"[0-9a-f]{64}", source_key) is None:
            fail("source key is invalid")
        if re.fullmatch(r"[0-9a-f]{64}", target_key) is None:
            fail("target key is invalid")
        if re.fullmatch(r"[0-9a-f]{64}", payload_digest) is None:
            fail("message digest is invalid")
        valid_uuid(source_generation, "source generation")
        valid_name(source_alias, "source alias")
        valid_uuid(target_generation, "target generation")
        with state_lock(self.root, "intents"):
            existing = self.intents()
            # An event id stays uniquely owned through the archive horizon, so reusing an
            # archived id would record a second delivery for one event. Only caller-chosen ids
            # are checked; a fresh uuid4 cannot realistically collide.
            if any(item.event_id == identifier for item in existing) or (
                event_id is not None and identifier in self._archived_months()
            ):
                fail("event id is unavailable")
            # The in-flight gate is per (source, target): this sender cannot start a second
            # send while its earlier event to this recipient is unresolved, but another
            # session's event must not block it. The recipient courier serializes effects.
            unresolved = [
                item
                for item in existing
                if item.source_key == source_key
                and item.target_key == target_key
                and item.status in {"PENDING", "REMOTE_AUTHORIZED"}
            ]
            if unresolved:
                blocker = min(unresolved, key=lambda item: intent_age_seconds(item.timestamp))
                age = intent_age_seconds(blocker.timestamp)
                if age >= ABANDONED_INTENT_SECONDS:
                    fail(
                        "target has an unresolved delivery intent from this sender: "
                        f"event {blocker.event_id} is still {blocker.status} "
                        f"({int(age)}s old -- age alone does not prove its send "
                        "finished or failed); this attempt "
                        "created no intent and sent nothing; it refuses only "
                        "another send from this session to this target, so "
                        "unrelated work still proceeds; if you accept that "
                        "event's uncertain outcome, record your disposition with "
                        f"`cross-agent-chat resolve {blocker.event_id}` -- a "
                        "disposition cancels nothing and does not make that "
                        "work safe to send again"
                    )
                fail(
                    "target has an unresolved delivery intent from this sender: "
                    f"event {blocker.event_id} is still {blocker.status} "
                    f"({int(age)}s old); this attempt created no intent and sent "
                    "nothing; do not resend that event -- wait for its recorded "
                    "result before sending again"
                )
            intent = Intent(
                schema_version=SCHEMA_VERSION,
                event_id=identifier,
                source_key=source_key,
                source_generation=source_generation,
                source_alias=source_alias,
                target_key=target_key,
                target_generation=target_generation,
                payload_digest=payload_digest,
                status="PENDING",
                timestamp=utc_now(),
            )
            rows = [*existing, intent]
            atomic_json(self.path, [item.to_dict() for item in rows])
        return identifier

    def claim_remote_authorization(
        self,
        *,
        event_id: str,
        source_generation: str,
        source_alias: str,
        target_key: str,
        target_generation: str,
        payload_digest: str,
    ) -> bool:
        """Atomically claim one exact authenticated intent for remote delivery."""
        valid_uuid(event_id, "event id")
        valid_uuid(source_generation, "source generation")
        valid_name(source_alias, "source alias")
        valid_uuid(target_generation, "target generation")
        for value, field in (
            (target_key, "target key"),
            (payload_digest, "message digest"),
        ):
            if re.fullmatch(r"[0-9a-f]{64}", value) is None:
                fail(f"{field} is invalid")
        with state_lock(self.root, "intents"):
            existing = self.intents()
            matches = [
                item
                for item in existing
                if (
                    item.event_id == event_id
                    and item.source_generation == source_generation
                    and item.source_alias == source_alias
                    and item.target_key == target_key
                    and item.target_generation == target_generation
                    and item.payload_digest == payload_digest
                    and item.status == "PENDING"
                )
            ]
            if len(matches) != 1:
                return False
            updated = [
                Intent(
                    schema_version=item.schema_version,
                    event_id=item.event_id,
                    source_key=item.source_key,
                    source_generation=item.source_generation,
                    source_alias=item.source_alias,
                    target_key=item.target_key,
                    target_generation=item.target_generation,
                    payload_digest=item.payload_digest,
                    status="REMOTE_AUTHORIZED" if item.event_id == event_id else item.status,
                    timestamp=utc_now() if item.event_id == event_id else item.timestamp,
                )
                for item in existing
            ]
            atomic_json(self.path, [item.to_dict() for item in updated])
            return True

    def mark(self, event_id: str, status: IntentStatus) -> None:
        valid_uuid(event_id, "event id")
        if status not in {
            "PENDING",
            "REMOTE_AUTHORIZED",
            "PRE_EFFECT_REJECTED",
            "TRANSPORT_ACCEPTED",
            "UNKNOWN_DELIVERY",
            "RESOLVED_BY_OWNER",
        }:
            fail("intent status is invalid")
        # A delivery outcome recorded after an owner disposition replaces it:
        # RESOLVED_BY_OWNER labels an unresolved row and is never a result.
        with state_lock(self.root, "intents"):
            existing = self.intents()
            if self._find_one(existing, event_id) is None:
                # A late outcome can still arrive for an archived row; the archive file is updated
                # in place.
                if self._mark_archived(event_id, status):
                    return
                fail("intent is unavailable")
            updated = self._write_status(existing, event_id, status)
            self._maybe_compact(updated)

    def _mark_archived(self, event_id: str, status: IntentStatus) -> bool:
        """Update one archived row inside its dated file; caller holds the lock."""
        month = self._archived_months().get(event_id)
        if month is None:
            return False
        rows = self._read_archive(month)
        if not any(item.event_id == event_id for item in rows):
            return False
        updated = [
            replace(item, status=status, timestamp=utc_now()) if item.event_id == event_id else item
            for item in rows
        ]
        atomic_json(self.archive / f"{month}.json", [item.to_dict() for item in updated])
        return True

    def resolve_by_owner(self, event_id: str) -> IntentStatus:
        """Record the owner's acceptance of one unresolved event and return its prior status.

        Eligibility and the write happen under the intents lock, so a concurrently
        recorded result is refused rather than overwritten.
        """
        valid_uuid(event_id, "event id")
        with state_lock(self.root, "intents"):
            existing = self.intents()
            current = self._find_one(existing, event_id)
            if current is None:
                # Archived rows have known results, but a late outcome can still mark one UNKNOWN
                # in place, so handle every status an archive can carry.
                archived = self.archived(event_id)
                if archived is None:
                    fail("intent is unavailable")
                if archived.status == "RESOLVED_BY_OWNER":
                    return archived.status
                if archived.status == "UNKNOWN_DELIVERY":
                    self._mark_archived(event_id, "RESOLVED_BY_OWNER")
                    return archived.status
                fail(
                    f"event {event_id} is {archived.status}, which is already decided; "
                    "nothing to resolve"
                )
            if current.status == "RESOLVED_BY_OWNER":
                return current.status
            # TRANSPORT_ACCEPTED and PRE_EFFECT_REJECTED are known results; resolving one
            # would overwrite a known result with an owner disposition.
            if current.status not in {"UNKNOWN_DELIVERY", "PENDING", "REMOTE_AUTHORIZED"}:
                fail(
                    f"event {event_id} is {current.status}, which is already decided; "
                    "nothing to resolve"
                )
            if current.status in {"PENDING", "REMOTE_AUTHORIZED"}:
                # A young row may still belong to a running send; unblocking its target would let
                # the owner start the same work again and have both arrive.
                age = intent_age_seconds(current.timestamp)
                if age < ABANDONED_INTENT_SECONDS:
                    fail(
                        f"event {event_id} is {current.status} and only "
                        f"{int(age)}s old, so it may still be in flight; wait until it "
                        f"is at least {int(ABANDONED_INTENT_SECONDS)}s old -- a "
                        "heuristic orphan test, not proof the send is gone -- then "
                        "resolve"
                    )
            updated = self._write_status(existing, event_id, "RESOLVED_BY_OWNER")
            self._maybe_compact(updated)
            return current.status

    @staticmethod
    def _find_one(existing: list[Intent], event_id: str) -> Intent | None:
        matches = [item for item in existing if item.event_id == event_id]
        if len(matches) > 1:
            fail("intent state contains duplicate events")
        return matches[0] if matches else None

    def _write_status(
        self, existing: list[Intent], event_id: str, status: IntentStatus
    ) -> list[Intent]:
        """Rewrite one row's status and return the new rows; caller holds the lock."""
        updated = [
            replace(item, status=status, timestamp=utc_now()) if item.event_id == event_id else item
            for item in existing
        ]
        atomic_json(self.path, [item.to_dict() for item in updated])
        return updated

    def _maybe_compact(self, rows: list[Intent]) -> None:
        """Best-effort archival while the intents lock is held.

        Runs only after a result has landed durably, and a failure is recorded as a
        diagnostic instead of raised, so it can never undo that transition. It never
        runs before or during a send, where a failed step could orphan an unresolved row.
        """
        try:
            self._compact(rows)
        except (ChatError, OSError) as error:
            with suppress(OSError, ChatError):
                atomic_json(
                    self.root / "intents-compaction-diagnostic.json",
                    {
                        "schema_version": SCHEMA_VERSION,
                        "at": utc_now(),
                        "error": f"{type(error).__name__}: {error}",
                    },
                )

    def _compact(self, rows: list[Intent]) -> None:
        """Archive rows with known results past the horizon; caller holds the lock.

        Old rows move to ``intents-archive/YYYY-MM.json`` with an ``ids.json`` index, so
        every event id stays checkable while the hot file stays small. Unresolved rows
        never move. Archives and index land before the hot file shrinks, so a crash can
        only duplicate a row (active lookup wins), never lose one.
        """
        if len(rows) < INTENT_COMPACTION_MIN_ROWS:
            return
        now = datetime.now(UTC)
        movable = [
            item
            for item in rows
            if item.status in _INTENT_TERMINAL_STATUSES
            and (now - _parse_timestamp(item.timestamp)).total_seconds()
            >= INTENT_ARCHIVE_AGE_SECONDS
        ]
        if len(movable) < INTENT_COMPACTION_MIN_ARCHIVED:
            return
        grouped: dict[str, dict[str, Intent]] = {}
        for item in movable:
            month = _parse_timestamp(item.timestamp).strftime("%Y-%m")
            grouped.setdefault(month, {})[item.event_id] = item
        ensure_private_dir(self.archive)
        index_path = self.archive / "ids.json"
        if not index_path.exists() and not self._archive_month_files():
            # Write an empty index before the first dated file, so an interrupted pass still
            # reads as "no archives yet"; dated files without ids.json then always mean a
            # lost index, which reads refuse and a later pass rebuilds.
            atomic_json(index_path, {"schema_version": SCHEMA_VERSION, "months": {}})
        written: dict[str, dict[str, Intent]] = {}
        for month, group in sorted(grouped.items()):
            merged = {item.event_id: item for item in self._read_archive(month)}
            merged.update(group)
            atomic_json(
                self.archive / f"{month}.json",
                [
                    item.to_dict()
                    for item in sorted(merged.values(), key=lambda entry: entry.timestamp)
                ],
            )
            written[month] = merged
        atomic_json(
            index_path,
            {"schema_version": SCHEMA_VERSION, "months": self._archive_index(written)},
        )
        moved = {item.event_id for item in movable}
        atomic_json(
            self.path,
            [item.to_dict() for item in rows if item.event_id not in moved],
        )

    def _archive_index(self, written: dict[str, dict[str, Intent]]) -> dict[str, str]:
        """Merge this pass's archived months into the durable id index.

        Archived rows never move, so updating only the months just written keeps the
        index exact. An unparsable index is rebuilt from the other dated files, and
        entries for missing month files are dropped.
        """
        present = self._archive_month_files()
        try:
            months_index = self._archived_months()
        except ChatError:
            months_index = {}
            # Files this pass just wrote are already in memory; only dated
            # files it did not touch need re-parsing to rebuild the index.
            for month in sorted(present.difference(written)):
                for item in self._read_archive(month):
                    months_index[item.event_id] = month
        months_index = {
            event_id: month for event_id, month in months_index.items() if month in present
        }
        for month, merged in written.items():
            for event_id in merged:
                months_index[event_id] = month
        return months_index


class DeliveryReceiptStore:
    """The transport's own durable proof of a provider-boundary acceptance.

    A courier writes one per-event file under ``delivered/`` before answering an
    accept request, so a caller that timed out or died can still learn the result.
    It binds the event id to the courier's (key, generation) and, for a native
    helper, the original session addressed. It proves transport acceptance only,
    never consumption, and is never written for a send that was not accepted.
    """

    _RECEIPT_KEYS: Final = frozenset({"schema_version", "event_id", "targets", "recorded_at"})
    _TARGET_KEYS: Final = frozenset({"target_key", "target_generation", "provider"})

    def __init__(self, root: Path) -> None:
        self.root = root
        self.dir = root / "delivered"

    def _path(self, event_id: str) -> Path:
        identifier = valid_uuid(event_id, "event id")
        return self.dir / f"{identifier}.json"

    def record(
        self, *, event_id: str, targets: list[dict[str, str]], recorded_at: str | None = None
    ) -> None:
        """Write the receipt for one accepted event id (idempotent overwrite)."""
        identifier = valid_uuid(event_id, "event id")
        if not targets:
            fail("delivery receipt requires at least one target identity")
        for target in targets:
            if set(target) != self._TARGET_KEYS:
                fail("delivery receipt target identity is invalid")
        ensure_private_dir(self.root)
        ensure_private_dir(self.dir)
        atomic_json(
            self.dir / f"{identifier}.json",
            {
                "schema_version": SCHEMA_VERSION,
                "event_id": identifier,
                "targets": targets,
                "recorded_at": recorded_at or utc_now(),
            },
        )
        # Receipts are written on the receiving Mac, so prune here rather than
        # rely on that Mac's own sending history.
        self.prune(RECEIPT_RETENTION_SECONDS)

    def _read(self, event_id: str) -> dict[str, Any] | None:
        path = self._path(event_id)
        if not path.exists():
            return None
        require_private_file(path)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ChatError("delivery receipt is invalid") from error
        if not isinstance(raw, dict) or not self._RECEIPT_KEYS <= set(raw) <= (
            self._RECEIPT_KEYS | {"confirmed"}
        ):
            fail("delivery receipt is invalid")
        if (
            raw.get("schema_version") != SCHEMA_VERSION
            or raw.get("event_id") != valid_uuid(event_id, "event id")
            or not isinstance(raw.get("targets"), list)
            or not raw["targets"]
            or not all(
                isinstance(target, dict)
                and set(target) == self._TARGET_KEYS
                and isinstance(target["target_key"], str)
                and re.fullmatch(r"[0-9a-f]{64}", target["target_key"]) is not None
                and isinstance(target["target_generation"], str)
                and UUID_RE.fullmatch(target["target_generation"]) is not None
                and target["provider"] in {"claude", "codex", "devin", "agy"}
                for target in raw["targets"]
            )
            or not isinstance(raw.get("recorded_at"), str)
            or (
                raw.get("confirmed") is not None
                and (
                    not isinstance(raw["confirmed"], dict)
                    or set(raw["confirmed"]) != {"from_status", "at"}
                    or not isinstance(raw["confirmed"]["from_status"], str)
                    or not isinstance(raw["confirmed"]["at"], str)
                )
            )
        ):
            fail("delivery receipt is invalid")
        return cast(dict[str, Any], raw)

    def receipt_for(
        self, *, event_id: str, target_key: str, target_generation: str
    ) -> dict[str, Any] | None:
        """The receipt only when it proves this exact (event, target) pair."""
        valid_uuid(event_id, "event id")
        if re.fullmatch(r"[0-9a-f]{64}", target_key) is None:
            fail("target key is invalid")
        valid_uuid(target_generation, "target generation")
        receipt = self._read(event_id)
        if receipt is None:
            return None
        for target in receipt["targets"]:
            if (
                target["target_key"] == target_key
                and target["target_generation"] == target_generation
            ):
                return receipt
        return None

    def confirm(self, event_id: str, *, from_status: str) -> None:
        """Annotate that an unresolved intent was settled late by this receipt."""
        receipt = self._read(event_id)
        if receipt is None or receipt.get("confirmed") is not None:
            return
        receipt["confirmed"] = {"from_status": from_status, "at": utc_now()}
        atomic_json(self._path(event_id), receipt)

    def prune(self, retention_seconds: float) -> int:
        """Drop receipts past the retention horizon; best-effort and bounded."""
        # A symlinked directory or entry is never followed: pruning must only
        # ever remove regular files the store itself wrote inside its root.
        if self.dir.is_symlink() or not self.dir.is_dir():
            return 0
        cutoff = datetime.now(UTC).timestamp() - retention_seconds
        pruned = 0
        for path in self.dir.iterdir():
            if re.fullmatch(r"[0-9a-f-]{36}\.json", path.name) is None:
                continue
            try:
                metadata = path.lstat()
                if not stat.S_ISREG(metadata.st_mode):
                    continue
                if metadata.st_mtime < cutoff:
                    path.unlink()
                    pruned += 1
            except OSError:
                continue
        return pruned


def authenticate_sender(
    routes: list[Route], provider: str, parent_pid: int, host_thread_id: str | None
) -> Route:
    if provider in {"claude", "devin", "agy"}:
        matches = [item for item in routes if item.provider == provider and item.pid == parent_pid]
        if len(matches) != 1:
            hint = (
                ": this session is not registered with Cross Agent Chat. Restart an "
                "interactive session with claude --resume; a one-shot `claude -p` run "
                "cannot send by itself, so send from the session that started it"
                if provider == "claude" and not matches
                else ""
            )
            fail(f"exact {provider.capitalize()} sender is unavailable{hint}")
        return matches[0]
    if provider == "codex":
        if host_thread_id is None:
            fail("Codex host thread identity is required")
        identifier = valid_uuid(host_thread_id, "Codex host thread identity")
        matches = [
            item
            for item in routes
            if item.provider == "codex" and item.session_id == identifier and item.pid == parent_pid
        ]
        if len(matches) != 1:
            fail("exact Codex sender is unavailable")
        return matches[0]
    fail("sender provider is invalid")
