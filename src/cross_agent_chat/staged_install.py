"""Set up providers and switch runtimes inside a transaction that can roll back."""

from __future__ import annotations

import base64
import hashlib
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from uuid import uuid4

from cross_agent_chat import __version__, broker_control, config_files
from cross_agent_chat.broker_control import BrokerControl
from cross_agent_chat.config_files import (
    ConfigurationChangedError,
    PathSnapshot,
    SettingsError,
    _restore_path,
    _safe_shared_mode,
    _snapshot_from_json,
    _snapshot_json,
    _snapshot_path,
)
from cross_agent_chat.core import ChatError, atomic_json, ensure_private_dir, remove_retired_locks
from cross_agent_chat.install_state import InstallReport, PreparedSetup
from cross_agent_chat.provider_config import SERVER_NAME

RELEASE_MARKER: Final = ".cross-agent-chat-release"


COMMITTED_RELEASE_MARKER: Final = "cross-agent-chat-runtime-v1:committed\n"


STAGED_RELEASE_MARKER_RE: Final = re.compile(
    r"cross-agent-chat-runtime-v1:staged:(?P<pid>[1-9][0-9]*):(?P<identity>[0-9a-f]{64})\n"
)


TRANSACTION_RELEASE_MARKER_RE: Final = re.compile(
    r"cross-agent-chat-runtime-v1:transaction:(?P<transaction>[0-9a-f]{32})\n"
)


class SetupRollbackError(SettingsError):
    """Setup failed and its provider-file rollback also failed."""

    def __init__(self, failure: Exception, rollback: Exception, backup: Path) -> None:
        super().__init__(f"setup failed: {failure}; setup rollback failed: {rollback}")
        self.failure = failure
        self.rollback = rollback
        self.backup = backup


@dataclass(frozen=True, slots=True)
class RecoveryTransaction:
    phase: str
    candidate: Path
    stable_entrypoint: Path
    current_snapshot: PathSnapshot
    entrypoint_snapshot: PathSnapshot
    config_backup: Path
    config_expected: dict[Path, PathSnapshot] | None
    previous_broker_loaded: bool
    previous_broker_healthy: bool
    package_tree_sha256: str


@dataclass(frozen=True, slots=True)
class RuntimeRemovalPlan:
    current: Path | None
    owned_releases: tuple[Path, ...]
    entrypoints: tuple[Path, ...]


def _package_tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for item in sorted(root.rglob("*"), key=lambda candidate: candidate.as_posix()):
        if item.name == RELEASE_MARKER:
            continue
        relative = item.relative_to(root).as_posix().encode()
        digest.update(len(relative).to_bytes(4, "big"))
        digest.update(relative)
        if item.is_symlink():
            target = os.readlink(item).encode()
            digest.update(b"L")
            digest.update(len(target).to_bytes(4, "big"))
            digest.update(target)
        elif item.is_file():
            digest.update(b"F")
            digest.update(item.read_bytes())
        elif item.is_dir():
            digest.update(b"D")
    return digest.hexdigest()


def _staged_release_owner(marker: Path) -> tuple[int, str] | None:
    if marker.is_symlink() or not marker.is_file():
        return None
    match = STAGED_RELEASE_MARKER_RE.fullmatch(marker.read_text(encoding="utf-8"))
    return None if match is None else (int(match.group("pid")), match.group("identity"))


def _running_commands() -> str:
    """Every process's command line; an empty answer is an error, never "nothing runs"."""
    result = subprocess.run(
        ["/bin/ps", "-Axww", "-o", "command="],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=10.0,
        check=False,
    )
    if result.returncode != 0 or not result.stdout:
        raise SettingsError("running processes could not be listed")
    return result.stdout


class StagedInstall(BrokerControl):
    """Set up providers and switch runtimes inside a transaction that can roll back."""

    def setup(
        self,
        verify: Callable[[], bool] | None = None,
        *,
        prepared: PreparedSetup | None = None,
    ) -> InstallReport:
        with self._exclusive_lock():
            return self._setup(verify, prepared=prepared)

    def _setup(
        self,
        verify: Callable[[], bool] | None = None,
        *,
        prepared: PreparedSetup | None = None,
    ) -> InstallReport:
        transaction = self._prepare_setup() if prepared is None else prepared
        candidates = self._setup_candidates(transaction)
        written: list[Path] = []
        try:
            if any(
                _snapshot_path(original.path) != original
                for original in transaction.originals.values()
            ):
                raise ConfigurationChangedError("provider configuration changed before setup write")
            shared_paths = self._shared_configuration_paths()
            for path, payload in transaction.payloads.items():
                destination = transaction.destinations[path]
                original = transaction.originals[destination]
                shared = path in shared_paths
                mode = (
                    _safe_shared_mode(original.mode)
                    if shared and original.kind == "file"
                    else 0o600
                )
                try:
                    current_destination = path.resolve(strict=False)
                except (OSError, RuntimeError) as error:
                    raise ConfigurationChangedError(
                        "provider configuration changed before setup write"
                    ) from error
                logical_original = transaction.originals.get(path)
                if (
                    current_destination != destination
                    or (logical_original is not None and _snapshot_path(path) != logical_original)
                    or _snapshot_path(destination) != original
                ):
                    raise ConfigurationChangedError(
                        "provider configuration changed before setup write"
                    )
                config_files._atomic_write(destination, payload, mode=mode)
                written.append(destination)
            if self.legacy_peers.exists():
                self.legacy_peers.unlink()
                written.append(self.legacy_peers)
            healthy = self.verify_configuration() if verify is None else verify()
            if not healthy:
                raise SettingsError("verification failed after setup")
        except (OSError, SettingsError) as failure:
            try:
                for path in reversed(written):
                    original = transaction.originals[path]
                    current = _snapshot_path(path)
                    if current == original:
                        continue
                    if current != candidates[path] or _snapshot_path(path) != candidates[path]:
                        raise ConfigurationChangedError(
                            "provider configuration changed during setup rollback"
                        )
                    _restore_path(transaction.originals[path])
            except (OSError, SettingsError) as rollback:
                raise SetupRollbackError(failure, rollback, transaction.backup) from failure
            raise
        return InstallReport(tuple(transaction.payloads), transaction.backup)

    def _backup_destination(self, relative: str) -> Path:
        if relative.startswith("CODEX_HOME/"):
            relative_path = Path(relative.removeprefix("CODEX_HOME/"))
            destination = self.codex_home / relative_path
        elif relative.startswith("CLAUDE_CONFIG_DIR/"):
            if self.claude_config_dir is None:
                raise SettingsError("backup manifest is invalid")
            relative_path = Path(relative.removeprefix("CLAUDE_CONFIG_DIR/"))
            destination = self.claude_config_dir / relative_path
        else:
            relative_path = Path(relative)
            destination = self.home / relative_path
        if (
            relative_path.is_absolute()
            or ".." in relative_path.parts
            or self._managed_root(destination.parent) is None
        ):
            raise SettingsError("backup manifest is invalid")
        return destination

    def _restore(self, backup: Path, *, expected: dict[Path, PathSnapshot] | None = None) -> None:
        manifest_path = backup / "manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            raise SettingsError("backup manifest is invalid")
        manifest = config_files._json_object(manifest_path)
        for relative, encoded in manifest.items():
            if not isinstance(relative, str):
                raise SettingsError("backup manifest is invalid")
            destination = self._backup_destination(relative)
            if expected is not None:
                if not isinstance(encoded, dict) or destination not in expected:
                    raise SettingsError("configuration rollback state is invalid")
                original = _snapshot_from_json(destination, encoded)
                current = _snapshot_path(destination)
                if current == original:
                    continue
                candidate = expected[destination]
                if current != candidate or _snapshot_path(destination) != candidate:
                    raise ConfigurationChangedError(
                        "provider configuration changed during rollback"
                    )
                _restore_path(original)
                continue
            if isinstance(encoded, dict):
                _restore_path(_snapshot_from_json(destination, encoded))
            elif encoded is None:
                destination.unlink(missing_ok=True)
            elif isinstance(encoded, str):
                try:
                    payload = base64.b64decode(encoded, validate=True)
                except ValueError as error:
                    raise SettingsError("backup manifest is invalid") from error
                config_files._atomic_write(destination, payload)
            else:
                raise SettingsError("backup manifest is invalid")

    def install(self) -> InstallReport:
        with self._exclusive_lock():
            return self._install()

    def _install(self) -> InstallReport:
        self._recover_unfinished_transaction()
        previous_broker_loaded = self.broker_is_loaded()
        previous_broker_healthy = previous_broker_loaded and self._wait_for_previous_broker_health()
        prepared_setup = self._prepare_setup()
        config_expected = self._setup_candidates(prepared_setup)
        report = self.setup(prepared=prepared_setup)
        service_transition_started = False
        try:
            # Existing couriers belong to still-running provider sessions. Keeping
            # their exact route generations preserves accepted in-memory queues;
            # fresh sessions load the newly installed hooks normally.
            service_transition_started = True
            self.activate()
            if not self._wait_for_broker_health(lambda timeout: self.verify(timeout=timeout)):
                raise SettingsError("background broker did not become healthy")
        except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as failure:
            rollback_failures: list[str] = []
            service_stopped = not service_transition_started
            if service_transition_started:
                try:
                    self._stop_broker()
                    service_stopped = True
                except (OSError, subprocess.SubprocessError, SettingsError) as error:
                    rollback_failures.append(f"broker stop failed: {error}")
            try:
                self._restore(report.backup, expected=config_expected)
            except (OSError, SettingsError) as error:
                rollback_failures.append(f"configuration restore failed: {error}")
            if previous_broker_loaded and (not service_transition_started or service_stopped):
                try:
                    if service_transition_started:
                        self.activate()
                    if previous_broker_healthy:
                        if not self._wait_for_previous_broker_health():
                            raise SettingsError("previous healthy broker did not become healthy")
                    elif not self.broker_is_loaded():
                        raise SettingsError("previous broker did not become loaded")
                except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as error:
                    rollback_failures.append(f"predecessor broker restore failed: {error}")
            if rollback_failures:
                raise SettingsError(
                    f"installation failed: {failure}; rollback failed: "
                    + "; ".join(rollback_failures)
                ) from failure
            raise
        return report

    def _validate_staged_runtime(self, staged_runtime: Path) -> Path:
        self._validate_runtime_roots()
        if staged_runtime.is_symlink() or not staged_runtime.is_dir():
            raise SettingsError("candidate staging failed: staged runtime is unavailable")
        try:
            staged = staged_runtime.resolve(strict=True)
            releases = self.releases.resolve(strict=True)
        except OSError as error:
            raise SettingsError(
                "candidate staging failed: staged runtime is unavailable"
            ) from error
        marker = staged / RELEASE_MARKER
        if (
            not releases.is_relative_to(self.home)
            or staged.parent != releases
            or not staged.name.startswith("release-")
            or _staged_release_owner(marker) is None
        ):
            raise SettingsError(
                "candidate staging failed: staged runtime is outside owned releases"
            )
        candidate = staged / "bin" / SERVER_NAME
        candidate_python = staged / "bin" / "python"
        if not candidate.is_file() or not os.access(candidate, os.X_OK):
            raise SettingsError("candidate staging failed: executable is unavailable")
        if not candidate_python.is_file() or not os.access(candidate_python, os.X_OK):
            raise SettingsError("candidate staging failed: Python runtime is unavailable")
        version = subprocess.run(
            [str(candidate), "--version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        if version.returncode != 0 or version.stdout.strip() != f"{SERVER_NAME} {__version__}":
            raise SettingsError("candidate staging failed: version verification failed")
        imported = subprocess.run(
            [str(candidate_python), "-c", "import cross_agent_chat"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        if imported.returncode != 0:
            raise SettingsError("candidate staging failed: import verification failed")
        broker_smoke = subprocess.run(
            [str(candidate), "_broker", "--help"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        if broker_smoke.returncode != 0:
            raise SettingsError("candidate staging failed: broker executable verification failed")
        self._configuration_destinations()
        self._payloads()
        _package_tree_digest(staged)
        return staged

    def _validate_runtime_pointer(self) -> PathSnapshot:
        snapshot = _snapshot_path(self.current_runtime)
        if snapshot.kind == "file":
            raise SettingsError("predecessor state is unknown: current runtime is not a symlink")
        if snapshot.kind == "symlink":
            if snapshot.target is None:
                raise SettingsError("predecessor state is unknown: current runtime is invalid")
            try:
                target = (self.current_runtime.parent / snapshot.target).resolve(strict=True)
                releases = self.releases.resolve(strict=True)
            except OSError as error:
                raise SettingsError(
                    "predecessor state is unknown: current runtime is unavailable"
                ) from error
            marker = target / RELEASE_MARKER
            if (
                target.parent != releases
                or not target.name.startswith("release-")
                or marker.is_symlink()
                or not marker.is_file()
                or marker.read_text(encoding="utf-8") != COMMITTED_RELEASE_MARKER
            ):
                raise SettingsError("predecessor state is unknown: current runtime is not owned")
        return snapshot

    def _record_transaction(
        self,
        transaction: Path,
        *,
        phase: str,
        staged: Path,
        stable_entrypoint: Path,
        current_snapshot: PathSnapshot,
        entrypoint_snapshot: PathSnapshot,
        config_backup: Path,
        previous_broker_loaded: bool,
        previous_broker_healthy: bool,
        package_tree_sha256: str,
        config_expected: dict[Path, PathSnapshot] | None = None,
    ) -> None:
        metadata: dict[str, object] = {
            "schema_version": 1,
            "phase": phase,
            "candidate_name": staged.name,
            "stable_entrypoint": str(stable_entrypoint.relative_to(self.home)),
            "current_snapshot": _snapshot_json(current_snapshot),
            "entrypoint_snapshot": _snapshot_json(entrypoint_snapshot),
            "config_backup": str(config_backup.relative_to(self.home)),
            "previous_broker_loaded": previous_broker_loaded,
            "previous_broker_healthy": previous_broker_healthy,
            "package_tree_sha256": package_tree_sha256,
        }
        if config_expected is not None:
            metadata["schema_version"] = 2
            metadata["config_expected"] = {
                self._backup_key(path): _snapshot_json(snapshot)
                for path, snapshot in config_expected.items()
            }
        atomic_json(transaction / "metadata.json", metadata)

    def _read_transaction(self, transaction: Path) -> RecoveryTransaction:
        metadata = config_files._json_object(transaction / "metadata.json")
        expected_keys = {
            "schema_version",
            "phase",
            "candidate_name",
            "stable_entrypoint",
            "current_snapshot",
            "entrypoint_snapshot",
            "config_backup",
            "previous_broker_loaded",
            "previous_broker_healthy",
            "package_tree_sha256",
        }
        schema_version = metadata.get("schema_version")
        if schema_version == 2:
            expected_keys.add("config_expected")
        if set(metadata) != expected_keys or schema_version not in {1, 2}:
            raise SettingsError("transaction metadata is invalid")
        phase = metadata["phase"]
        candidate_name = metadata["candidate_name"]
        stable_relative = metadata["stable_entrypoint"]
        backup_relative = metadata["config_backup"]
        previous_loaded = metadata["previous_broker_loaded"]
        previous_healthy = metadata["previous_broker_healthy"]
        package_digest = metadata["package_tree_sha256"]
        config_expected: dict[Path, PathSnapshot] | None = None
        if schema_version == 2:
            raw_expected = metadata["config_expected"]
            if not isinstance(raw_expected, dict):
                raise SettingsError("transaction metadata is invalid")
            config_expected = {}
            for relative, encoded in raw_expected.items():
                if not isinstance(relative, str):
                    raise SettingsError("transaction metadata is invalid")
                destination = self._backup_destination(relative)
                config_expected[destination] = _snapshot_from_json(destination, encoded)
        if (
            not isinstance(phase, str)
            or phase
            not in {
                "prepared",
                "runtime_switching",
                "runtime_switched",
                "config_writing",
                "config_written",
                "service_starting",
                "service_started",
                "committing",
                "committed",
            }
            or not isinstance(candidate_name, str)
            or not candidate_name.startswith("release-")
            or Path(candidate_name).name != candidate_name
            or not isinstance(stable_relative, str)
            or not isinstance(backup_relative, str)
            or not isinstance(previous_loaded, bool)
            or not isinstance(previous_healthy, bool)
            or not isinstance(package_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", package_digest) is None
        ):
            raise SettingsError("transaction metadata is invalid")
        stable_path = Path(stable_relative)
        backup_path = Path(backup_relative)
        if (
            stable_path.is_absolute()
            or backup_path.is_absolute()
            or ".." in stable_path.parts
            or ".." in backup_path.parts
            or stable_path.name != SERVER_NAME
        ):
            raise SettingsError("transaction metadata is invalid")
        stable = self._validate_stable_entrypoint(self.home / stable_path)
        backup = self.home / backup_path
        candidate = self.releases / candidate_name
        if phase != "prepared":
            try:
                valid_backup = backup.resolve(strict=True).parent == (
                    self.cache / "backups"
                ).resolve(strict=True)
            except OSError as error:
                raise SettingsError("transaction metadata is invalid") from error
            if not valid_backup:
                raise SettingsError("transaction metadata is invalid")
        marker = candidate / RELEASE_MARKER
        marker_text = (
            marker.read_text(encoding="utf-8")
            if marker.is_file() and not marker.is_symlink()
            else ""
        )
        if phase == "committed":
            marker_matches = marker_text == COMMITTED_RELEASE_MARKER
        elif phase == "committing":
            marker_matches = marker_text in {
                COMMITTED_RELEASE_MARKER,
                f"cross-agent-chat-runtime-v1:transaction:{transaction.name}\n",
            }
        else:
            marker_matches = marker_text == (
                f"cross-agent-chat-runtime-v1:transaction:{transaction.name}\n"
            )
        if re.fullmatch(r"[0-9a-f]{32}", transaction.name) is None or not marker_matches:
            raise SettingsError("transaction metadata is invalid")
        return RecoveryTransaction(
            phase=phase,
            candidate=candidate,
            stable_entrypoint=stable,
            current_snapshot=_snapshot_from_json(
                self.current_runtime, metadata["current_snapshot"]
            ),
            entrypoint_snapshot=_snapshot_from_json(stable, metadata["entrypoint_snapshot"]),
            config_backup=backup,
            config_expected=config_expected,
            previous_broker_loaded=previous_loaded,
            previous_broker_healthy=previous_healthy,
            package_tree_sha256=package_digest,
        )

    def _rollback_transition(
        self,
        *,
        transaction_path: Path,
        config_backup: Path,
        current_snapshot: PathSnapshot,
        entrypoint_snapshot: PathSnapshot,
        candidate: Path,
        runtime_transition_started: bool,
        config_transition_started: bool,
        service_transition_started: bool,
        previous_broker_loaded: bool,
        previous_broker_healthy: bool,
        cleanup_on_success: bool = True,
        config_expected: dict[Path, PathSnapshot] | None = None,
    ) -> None:
        failures: list[str] = []
        service_stopped = not service_transition_started
        if service_transition_started:
            try:
                self._stop_broker()
                service_stopped = True
            except (OSError, subprocess.SubprocessError, SettingsError) as error:
                failures.append(f"broker stop failed: {error}")
        if config_transition_started:
            try:
                if config_expected is None:
                    raise SettingsError("configuration rollback state is unavailable")
                self._restore(config_backup, expected=config_expected)
            except (OSError, SettingsError) as error:
                failures.append(f"configuration restore failed: {error}")
        if runtime_transition_started:
            for label, snapshot in (
                ("runtime pointer", current_snapshot),
                ("public entrypoint", entrypoint_snapshot),
            ):
                try:
                    _restore_path(snapshot)
                except (OSError, SettingsError) as error:
                    failures.append(f"{label} restore failed: {error}")
        if service_transition_started and previous_broker_loaded and service_stopped:
            try:
                self.activate()
                if previous_broker_healthy:
                    if not self._wait_for_previous_broker_health():
                        raise SettingsError("previous broker did not become healthy")
                elif not self.broker_is_loaded():
                    raise SettingsError("previous broker did not become loaded")
            except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as error:
                failures.append(f"predecessor broker restore failed: {error}")
        if failures:
            raise SettingsError("; ".join(failures))
        if cleanup_on_success:
            shutil.rmtree(transaction_path)
            config_files._fsync_directory(transaction_path.parent)
            if candidate.exists():
                self._remove_release(candidate)

    def _recover_unfinished_transaction(self) -> None:
        self._validate_runtime_roots()
        if not self.transactions.exists():
            return
        for preparing in self.transactions.glob(".preparing-*"):
            if preparing.is_dir() and not preparing.is_symlink():
                shutil.rmtree(preparing)
        for residue in self.transactions.iterdir():
            if residue.is_file() and not residue.is_symlink():
                residue.unlink()
        entries = list(self.transactions.iterdir())
        if not entries:
            return
        if len(entries) != 1 or entries[0].is_symlink() or not entries[0].is_dir():
            paths = ", ".join(str(entry) for entry in entries)
            raise SettingsError(
                f"predecessor state is unknown: transaction state is ambiguous: {paths}"
            )
        transaction_path = entries[0]
        try:
            transaction = self._read_transaction(transaction_path)
        except SettingsError as error:
            raise SettingsError(
                f"transaction state at {transaction_path} is invalid: {error}"
            ) from error
        if transaction.phase == "committed":
            try:
                if (
                    self.current_runtime.resolve(strict=True)
                    != transaction.candidate.resolve(strict=True)
                    or transaction.stable_entrypoint.resolve(strict=True)
                    != transaction.candidate / "bin" / SERVER_NAME
                    or _package_tree_digest(transaction.candidate)
                    != transaction.package_tree_sha256
                ):
                    raise SettingsError("committed transaction state is invalid")
            except OSError as error:
                raise SettingsError("committed transaction state is invalid") from error
            shutil.rmtree(transaction_path)
            config_files._fsync_directory(transaction_path.parent)
            return
        if transaction.phase == "prepared":
            shutil.rmtree(transaction_path)
            config_files._fsync_directory(transaction_path.parent)
            if transaction.candidate.exists():
                self._remove_release(transaction.candidate)
            return
        try:
            self._rollback_transition(
                transaction_path=transaction_path,
                config_backup=transaction.config_backup,
                config_expected=transaction.config_expected,
                current_snapshot=transaction.current_snapshot,
                entrypoint_snapshot=transaction.entrypoint_snapshot,
                candidate=transaction.candidate,
                runtime_transition_started=True,
                config_transition_started=transaction.phase
                in {
                    "config_writing",
                    "config_written",
                    "service_starting",
                    "service_started",
                    "committing",
                },
                service_transition_started=transaction.phase
                in {"service_starting", "service_started", "committing"},
                previous_broker_loaded=transaction.previous_broker_loaded,
                previous_broker_healthy=transaction.previous_broker_healthy,
            )
        except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as error:
            raise SettingsError(f"unfinished transaction recovery failed: {error}") from error

    def _remove_release(self, release: Path) -> None:
        self._validate_runtime_roots()
        if release.is_symlink() or not release.is_dir() or not release.name.startswith("release-"):
            raise SettingsError("refusing to remove an unowned runtime")
        releases = self.releases.resolve(strict=True)
        resolved = release.resolve(strict=True)
        marker = resolved / RELEASE_MARKER
        marker_text = marker.read_text(encoding="utf-8") if marker.is_file() else ""
        if (
            not releases.is_relative_to(self.home)
            or release.parent.resolve(strict=True) != releases
            or resolved.parent != releases
            or marker.is_symlink()
            or not marker.is_file()
            or (
                marker_text != COMMITTED_RELEASE_MARKER
                and STAGED_RELEASE_MARKER_RE.fullmatch(marker_text) is None
                and TRANSACTION_RELEASE_MARKER_RE.fullmatch(marker_text) is None
            )
        ):
            raise SettingsError("refusing to remove an unowned runtime")
        shutil.rmtree(resolved)

    def _prune_committed_releases(self, current: Path, previous: PathSnapshot) -> None:
        # Open sessions keep running couriers and MCP servers from the release they loaded.
        processes = _running_commands()
        retained = {current.resolve()}
        if previous.kind == "symlink" and previous.target is not None:
            retained.add((self.current_runtime.parent / previous.target).resolve())
        for release in self.releases.iterdir():
            marker = release / RELEASE_MARKER
            if (
                release.is_dir()
                and not release.is_symlink()
                and release.resolve() not in retained
                and f"/{release.name}/" not in processes
                and marker.is_file()
                and not marker.is_symlink()
                and marker.read_text(encoding="utf-8") == COMMITTED_RELEASE_MARKER
            ):
                self._remove_release(release)

    def _prune_abandoned_staged_releases(self, retained: set[Path] | None = None) -> None:
        self._validate_runtime_roots()
        if not self.releases.exists():
            return
        keep = set() if retained is None else {path.resolve() for path in retained}
        for release in self.releases.iterdir():
            if release.is_symlink() or not release.is_dir() or release.resolve() in keep:
                continue
            marker = release / RELEASE_MARKER
            owner = _staged_release_owner(marker)
            marker_text = (
                marker.read_text(encoding="utf-8")
                if marker.is_file() and not marker.is_symlink()
                else ""
            )
            transaction_owner = TRANSACTION_RELEASE_MARKER_RE.fullmatch(marker_text)
            if (
                owner is not None and broker_control._process_identity_digest(owner[0]) != owner[1]
            ) or (
                transaction_owner is not None
                and not (self.transactions / transaction_owner.group("transaction")).exists()
            ):
                self._remove_release(release)

    def install_staged(self, staged_runtime: Path, stable_entrypoint: Path) -> InstallReport:
        with self._exclusive_lock():
            return self._install_staged(staged_runtime, stable_entrypoint)

    def _install_staged(self, staged_runtime: Path, stable_entrypoint: Path) -> InstallReport:
        staged = self._validate_staged_runtime(staged_runtime)
        self._recover_unfinished_transaction()
        self._prune_abandoned_staged_releases({staged})
        stable = self._validate_stable_entrypoint(stable_entrypoint)
        self.executable = stable
        current_snapshot = self._validate_runtime_pointer()
        entrypoint_snapshot = _snapshot_path(stable)
        previous_broker_loaded = self.broker_is_loaded()
        if not previous_broker_loaded and not self._broker_port_is_available():
            raise SettingsError("predecessor broker state is unmanaged; no changes were made")
        previous_broker_healthy = previous_broker_loaded and self._wait_for_previous_broker_health()
        self._ensure_durable_parent(stable.parent)
        config_files._fsync_tree(staged)
        package_digest = _package_tree_digest(staged)

        ensure_private_dir(self.transactions)
        config_files._fsync_directory(self.runtime_root)
        config_files._fsync_directory(self.runtime_root.parent)
        config_files._fsync_directory(self.runtime_root.parent.parent)
        config_files._fsync_directory(self.home)
        prepared_setup = self._prepare_setup(stable)
        for destination in prepared_setup.destinations.values():
            self._ensure_durable_parent(destination.parent)
        transaction_id = uuid4().hex
        preparing_transaction = self.transactions / f".preparing-{transaction_id}"
        transaction = self.transactions / transaction_id
        ensure_private_dir(preparing_transaction)
        final_runtime = staged
        config_expected = self._setup_candidates(prepared_setup)

        def record(phase: str) -> None:
            self._record_transaction(
                transaction,
                phase=phase,
                staged=final_runtime,
                stable_entrypoint=stable,
                current_snapshot=current_snapshot,
                entrypoint_snapshot=entrypoint_snapshot,
                config_backup=prepared_setup.backup,
                previous_broker_loaded=previous_broker_loaded,
                previous_broker_healthy=previous_broker_healthy,
                package_tree_sha256=package_digest,
                config_expected=config_expected,
            )

        self._record_transaction(
            preparing_transaction,
            phase="prepared",
            staged=final_runtime,
            stable_entrypoint=stable,
            current_snapshot=current_snapshot,
            entrypoint_snapshot=entrypoint_snapshot,
            config_backup=prepared_setup.backup,
            previous_broker_loaded=previous_broker_loaded,
            previous_broker_healthy=previous_broker_healthy,
            package_tree_sha256=package_digest,
            config_expected=config_expected,
        )
        config_files._atomic_write(
            final_runtime / RELEASE_MARKER,
            f"cross-agent-chat-runtime-v1:transaction:{transaction_id}\n".encode(),
        )
        config_files._fsync_directory(self.releases)
        os.replace(preparing_transaction, transaction)
        config_files._fsync_directory(self.transactions)
        report: InstallReport | None = None
        service_transition_started = False
        runtime_transition_started = False
        config_transition_started = False
        try:
            if (
                _snapshot_path(self.current_runtime) != current_snapshot
                or _snapshot_path(stable) != entrypoint_snapshot
            ):
                raise SettingsError("runtime ownership changed before transition")
            record("runtime_switching")
            runtime_transition_started = True
            config_files._atomic_symlink(f"releases/{final_runtime.name}", self.current_runtime)
            config_files._atomic_symlink(str(self.current_runtime / "bin" / SERVER_NAME), stable)
            record("runtime_switched")
            record("config_writing")
            config_transition_started = True
            try:
                report = self.setup(prepared=prepared_setup)
            except SettingsError:
                config_transition_started = False
                raise
            record("config_written")
            record("service_starting")
            service_transition_started = True
            self.activate()
            record("service_started")
            if not self._wait_for_broker_health(
                lambda timeout: (
                    self.verify(timeout=timeout)
                    and _package_tree_digest(final_runtime) == package_digest
                )
            ):
                raise SettingsError("background broker did not become healthy")
            record("committing")
            config_files._atomic_write(
                final_runtime / RELEASE_MARKER, COMMITTED_RELEASE_MARKER.encode()
            )
        except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as failure:
            setup_rollback_failed = isinstance(failure, SetupRollbackError)
            try:
                self._rollback_transition(
                    transaction_path=transaction,
                    config_backup=prepared_setup.backup,
                    config_expected=config_expected,
                    current_snapshot=current_snapshot,
                    entrypoint_snapshot=entrypoint_snapshot,
                    candidate=final_runtime,
                    runtime_transition_started=runtime_transition_started,
                    config_transition_started=config_transition_started,
                    service_transition_started=service_transition_started,
                    previous_broker_loaded=previous_broker_loaded,
                    previous_broker_healthy=previous_broker_healthy,
                    cleanup_on_success=not setup_rollback_failed,
                )
                if setup_rollback_failed:
                    raise SettingsError(str(failure))
            except (OSError, subprocess.SubprocessError, ChatError, SettingsError) as rollback:
                raise SettingsError(
                    f"transition and rollback failed: {failure}; rollback failure: {rollback}"
                ) from failure
            raise SettingsError(f"transition failed but rollback succeeded: {failure}") from failure

        if report is None:
            raise SettingsError("installation transaction did not produce a report")
        record("committed")
        try:
            self._prune_committed_releases(final_runtime, current_snapshot)
        except (OSError, subprocess.SubprocessError, SettingsError) as error:
            # The install is already committed; leftover releases only cost disk space.
            print(f"cross-agent-chat: old releases were not removed: {error}", file=sys.stderr)
        remove_retired_locks(self.state)
        shutil.rmtree(transaction)
        config_files._fsync_directory(self.transactions)
        return report
