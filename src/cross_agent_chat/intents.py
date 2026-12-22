"""What this Mac sent and what became of it, without message text."""

from __future__ import annotations

import json
import re
import stat
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Literal, cast
from uuid import uuid4

from cross_agent_chat import core
from cross_agent_chat.core import (
    RECEIPT_RETENTION_SECONDS,
    SCHEMA_VERSION,
    UUID_RE,
    ChatError,
    Route,
    _parse_timestamp,
    ensure_private_dir,
    fail,
    intent_age_seconds,
    require_private_file,
    session_key,
    utc_now,
    valid_name,
    valid_uuid,
)

IntentStatus = Literal[
    "PENDING",
    "REMOTE_AUTHORIZED",
    "PRE_EFFECT_REJECTED",
    "TRANSPORT_ACCEPTED",
    "UNKNOWN_DELIVERY",
    "RESOLVED_BY_OWNER",
]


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
        with core.state_lock(self.root, "intents"):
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
            core.atomic_json(self.path, [item.to_dict() for item in rows])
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
        with core.state_lock(self.root, "intents"):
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
            core.atomic_json(self.path, [item.to_dict() for item in updated])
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
        with core.state_lock(self.root, "intents"):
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
        core.atomic_json(self.archive / f"{month}.json", [item.to_dict() for item in updated])
        return True

    def resolve_by_owner(self, event_id: str) -> IntentStatus:
        """Record the owner's acceptance of one unresolved event and return its prior status.

        Eligibility and the write happen under the intents lock, so a concurrently
        recorded result is refused rather than overwritten.
        """
        valid_uuid(event_id, "event id")
        with core.state_lock(self.root, "intents"):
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
        core.atomic_json(self.path, [item.to_dict() for item in updated])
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
                core.atomic_json(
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
            core.atomic_json(index_path, {"schema_version": SCHEMA_VERSION, "months": {}})
        written: dict[str, dict[str, Intent]] = {}
        for month, group in sorted(grouped.items()):
            merged = {item.event_id: item for item in self._read_archive(month)}
            merged.update(group)
            core.atomic_json(
                self.archive / f"{month}.json",
                [
                    item.to_dict()
                    for item in sorted(merged.values(), key=lambda entry: entry.timestamp)
                ],
            )
            written[month] = merged
        core.atomic_json(
            index_path,
            {"schema_version": SCHEMA_VERSION, "months": self._archive_index(written)},
        )
        moved = {item.event_id for item in movable}
        core.atomic_json(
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
        core.atomic_json(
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
        core.atomic_json(self._path(event_id), receipt)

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
