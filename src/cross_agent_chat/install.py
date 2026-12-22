"""Install and uninstall Cross Agent Chat."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import NoReturn, cast

from cross_agent_chat import config_files, provider_config
from cross_agent_chat.config_files import (
    PathSnapshot,
    SettingsError,
    _json_bytes,
    _restore_path,
    _shared_path_mode,
    _snapshot_path,
)
from cross_agent_chat.core import ChatError
from cross_agent_chat.install_state import _text
from cross_agent_chat.provider_config import (
    SERVER_NAME,
    _grok_config,
    _is_owned_agy_hook_group,
    _owned_hook_trust_keys,
    _remove_devin_hooks,
    _remove_hooks,
    _remove_owned_codex_server,
    _remove_server,
    _restore_hooks_feature,
    _strip_owned_toml_block,
)
from cross_agent_chat.staged_install import (
    COMMITTED_RELEASE_MARKER,
    RELEASE_MARKER,
    RuntimeRemovalPlan,
    StagedInstall,
)


class Installer(StagedInstall):
    """Install, verify and remove Cross Agent Chat for the selected providers."""

    def _update_json_for_uninstall(
        self,
        path: Path,
        transform: Callable[[dict[str, object]], None],
        *,
        recorded_paths: dict[str, str] | None,
        writes: dict[Path, tuple[PathSnapshot, bytes]],
    ) -> bytes:
        def transformed(_current: bytes) -> bytes:
            value = config_files._json_object(path)
            transform(value)
            return _json_bytes(value)

        return self._update_for_uninstall(
            path, transformed, recorded_paths=recorded_paths, writes=writes
        )

    def _update_for_uninstall(
        self,
        path: Path,
        transform: Callable[[bytes], bytes],
        *,
        recorded_paths: dict[str, str] | None,
        writes: dict[Path, tuple[PathSnapshot, bytes]],
    ) -> bytes:
        for attempt in range(5):
            if recorded_paths is not None:
                self._require_recorded_provider_paths(recorded_paths)
            before = path.read_bytes() if path.exists() else None
            payload = transform(before or b"")
            if recorded_paths is not None:
                self._require_recorded_provider_paths(recorded_paths)
            current = path.read_bytes() if path.exists() else None
            if current != before:
                if attempt < 4:
                    time.sleep(0.05)
                    continue
                break
            writes[path] = (_snapshot_path(path), payload)
            config_files._atomic_write(path, payload, mode=_shared_path_mode(path))
            return payload
        raise SettingsError(f"provider configuration kept changing during uninstall: {path}")

    def _rollback_uninstall_writes(
        self,
        writes: dict[Path, tuple[PathSnapshot, bytes]],
        *,
        broker_was_loaded: bool,
    ) -> tuple[Exception, ...]:
        failures: list[Exception] = []
        for path, (snapshot, payload) in reversed(tuple(writes.items())):
            try:
                current = path.read_bytes() if path.exists() else None
                if current == payload:
                    _restore_path(snapshot)
            except (OSError, SettingsError) as error:
                failures.append(error)
        if broker_was_loaded:
            try:
                self.activate()
            except (OSError, SettingsError, ChatError, subprocess.SubprocessError) as error:
                failures.append(error)
        return tuple(failures)

    def _raise_uninstall_failure(
        self,
        failure: Exception,
        writes: dict[Path, tuple[PathSnapshot, bytes]],
        *,
        broker_was_loaded: bool,
    ) -> NoReturn:
        rollback_failures = self._rollback_uninstall_writes(
            writes,
            broker_was_loaded=broker_was_loaded,
        )
        if rollback_failures:
            raise SettingsError(
                f"uninstall failed: {failure}; rollback failed: {rollback_failures[0]}"
            ) from failure
        raise failure

    def _remove_runtime_state(self) -> bool:
        """Retire transient routes without erasing durable delivery intent evidence.

        Returns whether durable intent state remains for the owner to inspect.
        """
        if not self.state.exists():
            return False
        if self.state.is_symlink() or not self.state.is_dir():
            raise SettingsError("runtime state ownership is invalid")
        for routes in (
            self.state / "routes.json",
            self.state / "devin-routes.json",
            self.state / "external-endpoints-v1.json",
            *self.state.glob("external-callback-*.json"),
        ):
            if routes.is_symlink() or routes.is_file():
                routes.unlink()
            elif routes.exists():
                raise SettingsError("transient route state is invalid")
        intents = self.state / "intents.json"
        if intents.exists() or intents.is_symlink():
            return True
        shutil.rmtree(self.state)
        return False

    def _provider_path_has_remaining_owner(
        self, provider_path: str, remaining: list[dict[str, object]]
    ) -> bool:
        current_path = self._provider_paths()[provider_path]
        for metadata in remaining:
            paths = self._metadata_provider_paths(metadata)
            if paths is None or paths.get(provider_path) == current_path:
                return True
        return False

    def _prepare_runtime_removal(
        self,
        stable_entrypoint: Path | None,
        managed_entrypoints: tuple[Path, ...] = (),
    ) -> RuntimeRemovalPlan | None:
        self._validate_runtime_roots()
        self._prune_abandoned_staged_releases()
        owned_releases = (
            tuple(
                release
                for release in self.releases.iterdir()
                if release.is_dir()
                and not release.is_symlink()
                and release.name.startswith("release-")
                and (release / RELEASE_MARKER).is_file()
                and not (release / RELEASE_MARKER).is_symlink()
                and (release / RELEASE_MARKER).read_text(encoding="utf-8")
                == COMMITTED_RELEASE_MARKER
            )
            if self.releases.exists()
            else ()
        )
        if not self.current_runtime.is_symlink():
            if self.current_runtime.exists():
                raise SettingsError("installed runtime ownership is invalid")
            if not owned_releases:
                return None
            expected = (self.current_runtime / "bin" / SERVER_NAME).resolve(strict=False)
            owned_targets = {
                expected,
                *(
                    (release / "bin" / SERVER_NAME).resolve(strict=False)
                    for release in owned_releases
                ),
            }
            residue_entrypoints = tuple(
                path
                for path in {stable_entrypoint, self.executable, *managed_entrypoints}
                if path is not None
                and path.is_symlink()
                and (path.parent / os.readlink(path)).resolve(strict=False) in owned_targets
            )
            return RuntimeRemovalPlan(
                current=None,
                owned_releases=owned_releases,
                entrypoints=residue_entrypoints,
            )
        try:
            current = self.current_runtime.resolve(strict=True)
            releases = self.releases.resolve(strict=True)
            executable = self.executable.resolve(strict=True)
        except OSError as error:
            raise SettingsError("installed runtime ownership is invalid") from error
        expected = current / "bin" / SERVER_NAME
        current_marker = current / RELEASE_MARKER
        if (
            current.parent != releases
            or not releases.is_relative_to(self.home)
            or not current.name.startswith("release-")
            or executable != expected
            or current_marker.is_symlink()
            or not current_marker.is_file()
            or current_marker.read_text(encoding="utf-8") != COMMITTED_RELEASE_MARKER
        ):
            raise SettingsError("installed runtime ownership is invalid")
        entrypoints: list[Path] = []
        for candidate in {stable_entrypoint, self.executable, *managed_entrypoints}:
            if candidate is None or not candidate.is_symlink() or candidate in entrypoints:
                continue
            try:
                if candidate.resolve(strict=True) == expected:
                    entrypoints.append(candidate)
            except OSError as error:
                raise SettingsError("installed runtime ownership is invalid") from error
        return RuntimeRemovalPlan(
            current=current,
            owned_releases=owned_releases,
            entrypoints=tuple(entrypoints),
        )

    def _remove_installed_runtime(self, plan: RuntimeRemovalPlan | None) -> None:
        if plan is None:
            self._prune_abandoned_staged_releases()
            return
        expected = (
            plan.current / "bin" / SERVER_NAME
            if plan.current is not None
            else (self.current_runtime / "bin" / SERVER_NAME).resolve(strict=False)
        )
        try:
            if (
                plan.current is not None
                and self.current_runtime.resolve(strict=True) != plan.current
            ):
                raise SettingsError("installed runtime ownership changed during uninstall")
            if plan.current is None and (
                self.current_runtime.exists() or self.current_runtime.is_symlink()
            ):
                raise SettingsError("installed runtime ownership changed during uninstall")
            for entrypoint in plan.entrypoints:
                if not entrypoint.is_symlink():
                    raise SettingsError("installed runtime ownership changed during uninstall")
                if plan.current is not None:
                    matches = entrypoint.resolve(strict=True) == expected
                else:
                    owned_targets = {
                        expected,
                        *(
                            (release / "bin" / SERVER_NAME).resolve(strict=False)
                            for release in plan.owned_releases
                        ),
                    }
                    matches = (entrypoint.parent / os.readlink(entrypoint)).resolve(
                        strict=False
                    ) in owned_targets
                if not matches:
                    raise SettingsError("installed runtime ownership changed during uninstall")
        except OSError as error:
            raise SettingsError("installed runtime ownership changed during uninstall") from error
        self._prune_abandoned_staged_releases()
        for public_entrypoint in plan.entrypoints:
            public_entrypoint.unlink()
        if plan.current is not None:
            self.current_runtime.unlink()
        for release in plan.owned_releases:
            self._remove_release(release)
        with suppress(OSError):
            self.releases.rmdir()
        if self.transactions.exists():
            shutil.rmtree(self.transactions)
        with suppress(OSError):
            self.runtime_root.rmdir()

    def uninstall(self) -> bool:
        with self._exclusive_lock():
            return self._uninstall()

    def _uninstall(self) -> bool:
        if "codex" in self.providers:
            self._codex_config_text()
        self._recover_unfinished_transaction()
        recorded_metadata = config_files._json_object(self.install_state)
        recorded_schema = recorded_metadata.get("schema_version")
        if recorded_schema in {4, 5}:
            # Schema 4/5 records carry their own provider ownership, so re-deriving would
            # read an unselected provider's live configuration for nothing.
            metadata = recorded_metadata
        else:
            # Schemas 1-3 have no recorded ownership and go through the legacy normalizer,
            # which reads settings only when no install record exists at all.
            metadata = self._install_metadata(
                {} if recorded_metadata else config_files._json_object(self.claude_settings)
            )
        recorded_paths = self._metadata_provider_paths(metadata)
        if recorded_paths is not None:
            self._require_recorded_provider_paths(recorded_paths)
        destinations = self._configuration_destinations()
        if "claude" in self.providers:
            config_files._json_object(destinations[self.claude_settings])
            config_files._json_object(destinations[self.claude_config])
        if "codex" in self.providers:
            config_files._json_object(destinations[self.codex_hooks])
            codex_preflight = self._codex_config_text()
            if codex_preflight is not None:
                _remove_owned_codex_server(_strip_owned_toml_block(codex_preflight))
        if self.devin_hooks is not None:
            config_files._json_object(destinations[self.devin_hooks])
            config_files._json_object(destinations[self.devin_mcp])
        if "agy" in self.providers:
            config_files._json_object(destinations[self.agy_mcp])
            config_files._json_object(destinations[self.agy_hooks])
        if "grok" in self.providers:
            _grok_config(_text(destinations[self.grok_config]), None)
            config_files._json_object(destinations[self.grok_hooks])
        uninstall_writes: dict[Path, tuple[PathSnapshot, bytes]] = {}
        stable_entrypoint = self.home / cast(str, metadata["stable_entrypoint"])
        managed_entrypoints = tuple(
            self.home / cast(str, item)
            for item in cast(list[object], metadata["managed_entrypoints"])
        )
        remaining_profiles = self._remaining_profile_metadata()
        other_profile_installs = bool(remaining_profiles)
        claude_settings_has_remaining_owner = (
            self._provider_path_has_remaining_owner("claude_settings", remaining_profiles)
            if "claude" in self.providers
            else False
        )
        codex_config_has_remaining_owner = (
            self._provider_path_has_remaining_owner("codex_config", remaining_profiles)
            if "codex" in self.providers
            else False
        )
        codex_hooks_has_remaining_owner = (
            self._provider_path_has_remaining_owner("codex_hooks", remaining_profiles)
            if "codex" in self.providers
            else False
        )
        devin_hooks_has_remaining_owner = (
            self._provider_path_has_remaining_owner("devin_hooks", remaining_profiles)
            if self.devin_hooks is not None
            else False
        )
        runtime_removal = (
            None
            if other_profile_installs
            else self._prepare_runtime_removal(stable_entrypoint, managed_entrypoints)
        )
        broker_was_loaded = False if other_profile_installs else self.broker_is_loaded()
        if not other_profile_installs:
            self._stop_broker()

        def remove_owned_configuration() -> bool:
            current_destinations = destinations
            durable_intents_preserved = (self.state / "intents.json").exists()
            if not other_profile_installs:
                self._stop_couriers()
                durable_intents_preserved = self._remove_runtime_state()
            if recorded_paths is not None:
                self._require_recorded_provider_paths(recorded_paths)
            if "codex" in self.providers and not codex_config_has_remaining_owner:
                for attempt in range(5):
                    if recorded_paths is not None:
                        self._require_recorded_provider_paths(recorded_paths)
                    current_destinations = self._configuration_destinations()
                    codex_hooks = config_files._json_object(current_destinations[self.codex_hooks])
                    owned_trust_keys = _owned_hook_trust_keys(codex_hooks, self.codex_hooks)
                    codex_text = self._codex_config_text()
                    if codex_text is None:
                        break
                    stripped = _strip_owned_toml_block(codex_text)
                    stripped = _remove_owned_codex_server(stripped)
                    stripped = provider_config._remove_owned_hook_trust(stripped, owned_trust_keys)
                    if recorded_schema in {4, 5}:
                        stripped = _restore_hooks_feature(
                            stripped,
                            cast(dict[str, object], metadata["codex_hooks_feature"]),
                        )
                    if stripped == codex_text:
                        break
                    if self._codex_config_text() != codex_text:
                        current_destinations = self._configuration_destinations()
                        if attempt < 4:
                            time.sleep(0.05)
                        continue
                    codex_destination = current_destinations[self.codex_config]
                    payload = stripped.lstrip("\n").encode()
                    uninstall_writes[codex_destination] = (
                        _snapshot_path(codex_destination),
                        payload,
                    )
                    config_files._atomic_write(
                        codex_destination,
                        payload,
                        mode=_shared_path_mode(codex_destination),
                    )
                    break
                else:
                    raise SettingsError(
                        f"Codex config.toml kept changing during uninstall: {self.codex_config}; "
                        "re-run uninstall"
                    )
            if "codex" in self.providers and not codex_hooks_has_remaining_owner:
                self._update_json_for_uninstall(
                    current_destinations[self.codex_hooks],
                    _remove_hooks,
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )
            if "claude" in self.providers and not claude_settings_has_remaining_owner:
                previous = cast(dict[str, object], metadata["claude_cross_session_inbound"])

                def remove_claude_settings(value: dict[str, object]) -> None:
                    _remove_hooks(value)
                    if value.get("crossSessionInbound") == "accept":
                        if cast(bool, previous["present"]):
                            value["crossSessionInbound"] = previous["value"]
                        else:
                            value.pop("crossSessionInbound", None)

                self._update_json_for_uninstall(
                    current_destinations[self.claude_settings],
                    remove_claude_settings,
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )

            for _, name, path in self._json_mcp_configs():
                if not self._provider_path_has_remaining_owner(name, remaining_profiles):
                    self._update_json_for_uninstall(
                        current_destinations[path],
                        _remove_server,
                        recorded_paths=recorded_paths,
                        writes=uninstall_writes,
                    )
            if "agy" in self.providers and not self._provider_path_has_remaining_owner(
                "agy_hooks", remaining_profiles
            ):

                def remove_agy_hooks(value: dict[str, object]) -> None:
                    # Match by shape, not by this executable's path: uninstall may run
                    # from a different entrypoint than the one the hooks name.
                    if _is_owned_agy_hook_group(value.get(SERVER_NAME)):
                        del value[SERVER_NAME]

                self._update_json_for_uninstall(
                    current_destinations[self.agy_hooks],
                    remove_agy_hooks,
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )
            if "grok" in self.providers and not self._provider_path_has_remaining_owner(
                "grok_hooks", remaining_profiles
            ):
                self._update_json_for_uninstall(
                    current_destinations[self.grok_hooks],
                    _remove_hooks,
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )
                self._update_for_uninstall(
                    current_destinations[self.grok_config],
                    lambda text: _grok_config(text.decode(), None).encode(),
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )
            if self.devin_hooks is not None and not devin_hooks_has_remaining_owner:

                def remove_devin_hooks(value: dict[str, object]) -> None:
                    hooks = value.get("hooks")
                    if isinstance(hooks, dict):
                        _remove_devin_hooks(cast(dict[str, object], hooks))

                self._update_json_for_uninstall(
                    current_destinations[self.devin_hooks],
                    remove_devin_hooks,
                    recorded_paths=recorded_paths,
                    writes=uninstall_writes,
                )
            if not other_profile_installs:
                self.bridge_marker.unlink(missing_ok=True)
                current_destinations[self.launch_agent].unlink(missing_ok=True)
                self.legacy_peers.unlink(missing_ok=True)
            if self.cache.exists() and not other_profile_installs:
                shutil.rmtree(self.cache)
            if not other_profile_installs:
                self._remove_installed_runtime(runtime_removal)
            current_destinations[self.install_state].unlink(missing_ok=True)
            with suppress(OSError):
                self.install_state.parent.rmdir()
            return durable_intents_preserved

        try:
            return remove_owned_configuration()
        except (OSError, SettingsError, ChatError, subprocess.SubprocessError) as failure:
            self._raise_uninstall_failure(
                failure, uninstall_writes, broker_was_loaded=broker_was_loaded
            )


def discover_executable(invoked_as: Path | None = None) -> Path:
    candidate = invoked_as if invoked_as is not None else None
    if candidate is not None and (candidate.is_absolute() or candidate.parent != Path(".")):
        try:
            expanded = candidate.expanduser().absolute()
            expanded.resolve(strict=True)
            return expanded
        except OSError as error:
            raise SettingsError("cross-agent-chat executable is unavailable") from error
    discovered = shutil.which(SERVER_NAME)
    if discovered is None:
        raise SettingsError("cross-agent-chat executable is not on PATH")
    path = Path(discovered).absolute()
    try:
        path.resolve(strict=True)
    except OSError as error:
        raise SettingsError("cross-agent-chat executable is unavailable") from error
    return path
