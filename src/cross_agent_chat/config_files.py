"""Read, snapshot, write and restore configuration files atomically."""

from __future__ import annotations

import base64
import json
import os
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast
from uuid import uuid4


class SettingsError(RuntimeError):
    """A safe setup or configuration failure."""


class NoProviderRootsError(SettingsError):
    """No provider configuration roots exist for this profile."""


class ConfigurationChangedError(SettingsError):
    """Provider configuration changed before setup writes or guarded rollback."""


@dataclass(frozen=True, slots=True)
class PathSnapshot:
    path: Path
    kind: Literal["absent", "file", "symlink"]
    payload: bytes | None = None
    mode: int | None = None
    target: str | None = None


def _json_object(path: Path) -> dict[str, object]:
    if not path.exists():
        return {}
    try:
        text = path.read_text(encoding="utf-8")
        # Providers can leave an empty config file behind; it holds no settings.
        raw = json.loads(text) if text.strip() else {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SettingsError(f"invalid JSON: {path}") from error
    if not isinstance(raw, dict):
        raise SettingsError(f"expected a JSON object: {path}")
    return cast(dict[str, object], raw)


def _json_bytes(value: dict[str, object]) -> bytes:
    return (json.dumps(value, indent=2) + "\n").encode()


def _atomic_write(path: Path, payload: bytes, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, mode)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        path.chmod(mode)
        _fsync_directory(path.parent)
    finally:
        if temporary.exists():
            temporary.unlink()


def _safe_shared_mode(mode: int | None) -> int:
    return 0o600 if mode is None else (mode & 0o755) | 0o600


def _shared_path_mode(path: Path) -> int:
    try:
        return _safe_shared_mode(stat.S_IMODE(path.stat().st_mode))
    except OSError:
        return 0o600


def _snapshot_path(path: Path) -> PathSnapshot:
    if path.is_symlink():
        return PathSnapshot(path=path, kind="symlink", target=os.readlink(path))
    if not path.exists():
        return PathSnapshot(path=path, kind="absent")
    if not path.is_file():
        raise SettingsError(f"expected a file or symlink: {path}")
    return PathSnapshot(
        path=path,
        kind="file",
        payload=path.read_bytes(),
        mode=stat.S_IMODE(path.stat().st_mode),
    )


def _remove_path(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.exists():
        raise SettingsError(f"refusing to replace a directory: {path}")


def _atomic_symlink(target: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.parent / f".{path.name}.{uuid4().hex}.tmp"
    try:
        os.symlink(target, temporary)
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _fsync_tree(root: Path) -> None:
    for item in sorted(root.rglob("*"), key=lambda path: len(path.parts), reverse=True):
        if item.is_symlink():
            continue
        if item.is_dir():
            _fsync_directory(item)
            continue
        descriptor = os.open(item, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    _fsync_directory(root)


def _restore_path(snapshot: PathSnapshot) -> None:
    existed = snapshot.path.is_symlink() or snapshot.path.exists()
    _remove_path(snapshot.path)
    if snapshot.kind == "absent":
        if existed:
            _fsync_directory(snapshot.path.parent)
        return
    if snapshot.kind == "symlink":
        if snapshot.target is None:
            raise SettingsError("symlink snapshot is incomplete")
        _atomic_symlink(snapshot.target, snapshot.path)
        return
    if snapshot.payload is None or snapshot.mode is None:
        raise SettingsError("file snapshot is incomplete")
    _atomic_write(snapshot.path, snapshot.payload, snapshot.mode)


def _snapshot_json(snapshot: PathSnapshot) -> dict[str, object]:
    return {
        "kind": snapshot.kind,
        "payload": None
        if snapshot.payload is None
        else base64.b64encode(snapshot.payload).decode("ascii"),
        "mode": snapshot.mode,
        "target": snapshot.target,
    }


def _snapshot_from_json(path: Path, raw: object) -> PathSnapshot:
    if not isinstance(raw, dict):
        raise SettingsError("transaction snapshot is invalid")
    value = cast(dict[object, object], raw)
    if set(value) != {"kind", "payload", "mode", "target"}:
        raise SettingsError("transaction snapshot is invalid")
    kind = value["kind"]
    payload = value["payload"]
    mode = value["mode"]
    target = value["target"]
    if kind == "absent" and payload is None and mode is None and target is None:
        return PathSnapshot(path=path, kind="absent")
    if kind == "symlink" and payload is None and mode is None and isinstance(target, str):
        return PathSnapshot(path=path, kind="symlink", target=target)
    if (
        kind == "file"
        and isinstance(payload, str)
        and isinstance(mode, int)
        and not isinstance(mode, bool)
        and 0 <= mode <= 0o777
        and target is None
    ):
        try:
            decoded = base64.b64decode(payload, validate=True)
        except ValueError as error:
            raise SettingsError("transaction snapshot is invalid") from error
        return PathSnapshot(path=path, kind="file", payload=decoded, mode=mode)
    raise SettingsError("transaction snapshot is invalid")
