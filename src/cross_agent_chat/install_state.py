"""Where everything is installed, what it should contain, and what was recorded."""

from __future__ import annotations

import fcntl
import hashlib
import importlib.util
import json
import os
import plistlib
import time
import tomllib
from collections.abc import Iterable, Iterator, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, cast
from uuid import uuid4

import tomlkit
from tomlkit.exceptions import TOMLKitError

from cross_agent_chat import config_files
from cross_agent_chat.config_files import (
    ConfigurationChangedError,
    NoProviderRootsError,
    PathSnapshot,
    SettingsError,
    _json_bytes,
    _safe_shared_mode,
    _snapshot_json,
    _snapshot_path,
)
from cross_agent_chat.core import ensure_private_dir, require_private_file, valid_device
from cross_agent_chat.devin import devin_profile_root
from cross_agent_chat.grok import HOOK_OPERATIONS as GROK_HOOK_OPERATIONS
from cross_agent_chat.iterm2_bridge import MARKER as ITERM2_MARKER
from cross_agent_chat.native_helper import (
    native_helper_create_hook_group,
    native_helper_dispatch_hook_group,
)
from cross_agent_chat.provider_config import (
    OWNED_MCP_TOOLS,
    OWNED_TOML_END,
    OWNED_TOML_START,
    SERVER_NAME,
    _agy_hook_group,
    _codex_owned_toml,
    _enable_hooks_feature,
    _grok_config,
    _hook_group,
    _mcp_route,
    _merge_devin_hook,
    _merge_hook,
    _merge_native_helper_hooks,
    _native_helper_startup_hook_group,
    _owned_hook,
    _owned_hook_native_queue,
    _remove_owned_codex_tool_approval_overrides,
    _retain_matching_owned_command_hook_trust,
    _strip_owned_toml_block,
    _toml_servers,
)
from cross_agent_chat.tailnet import valid_tailnet_address

LAUNCH_AGENT_LABEL: Final = "io.github.kwonsyup.cross-agent-chat"


SUPPORTED_PROVIDERS: Final = ("claude", "codex", "devin", "agy", "grok")


DEVIN_HOOK_EVENTS: Final = (
    "SessionStart",
    "SessionEnd",
    "Stop",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
)


_PROVIDER_PATH_NAMES: Final[dict[str, tuple[str, ...]]] = {
    "claude": ("claude_settings", "claude_config"),
    "codex": ("codex_config", "codex_hooks"),
    "devin": ("devin_mcp", "devin_hooks"),
    "agy": ("agy_mcp", "agy_hooks"),
    "grok": ("grok_config", "grok_hooks"),
}


_MISSING_ROOT_REMEDY: Final = (
    "open the intended installed coding tool normally with its existing account so "
    "it creates its configuration root (for a non-default profile, set CODEX_HOME "
    "or CLAUDE_CONFIG_DIR to that profile), then re-run setup"
)


@dataclass(frozen=True, slots=True)
class InstallReport:
    changed_paths: tuple[Path, ...]
    backup: Path


@dataclass(frozen=True, slots=True)
class PreparedSetup:
    payloads: dict[Path, bytes]
    destinations: dict[Path, Path]
    originals: dict[Path, PathSnapshot]
    backup: Path


@dataclass(frozen=True, slots=True)
class SetupPlan:
    providers: tuple[str, ...]
    roots: dict[str, Path]
    managed_paths: tuple[Path, ...]
    effects: tuple[str, ...]

    def describe(self) -> str:
        return "\n".join(
            [
                "Cross Agent Chat setup plan:",
                *(f"  {effect}" for effect in self.effects),
                "Managed paths:",
                *(f"  {path}" for path in self.managed_paths),
            ]
        )


def default_device() -> str:
    candidate = os.uname().nodename.split(".", maxsplit=1)[0].lower()
    try:
        return valid_device(candidate)
    except RuntimeError as error:
        raise SettingsError("hostname cannot be used as a device name; pass --device") from error


def _installed_mcp_device(server: object, provider: str) -> str:
    if not isinstance(server, MutableMapping):
        raise SettingsError("installed Cross Agent Chat device identity is invalid")
    command = server.get("command")
    arguments = server.get("args")
    expected_prefix = ("_mcp", "--provider", provider, "--device")
    if (
        not isinstance(command, str)
        or Path(command).name != SERVER_NAME
        or not isinstance(arguments, list)
        or len(arguments) != 5
        or tuple(arguments[:4]) != expected_prefix
        or not isinstance(arguments[4], str)
    ):
        raise SettingsError("installed Cross Agent Chat device identity is invalid")
    try:
        return valid_device(arguments[4])
    except RuntimeError as error:
        raise SettingsError("installed Cross Agent Chat device identity is invalid") from error


def _text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeDecodeError) as error:
        raise SettingsError(f"provider configuration is unreadable: {path}") from error


def _agy_config_path(home: Path, filename: str) -> Path:
    """agy migrates a legacy regular file over the shared config at startup."""
    legacy = home / ".gemini" / "antigravity-cli" / filename
    shared = home / ".gemini" / "config" / filename
    if legacy.is_symlink():
        if legacy.resolve() != shared.resolve():
            raise SettingsError(f"Antigravity legacy config points elsewhere: {legacy}")
        return shared
    if not legacy.exists():
        return shared
    if shared.exists() and legacy.resolve() != shared.resolve():

        def retained(old: object, new: object) -> bool:
            if isinstance(old, dict) and isinstance(new, dict):
                return all(k in new and retained(v, new[k]) for k, v in old.items())
            return old == new

        if shared.is_symlink() or not retained(
            config_files._json_object(shared), config_files._json_object(legacy)
        ):
            raise SettingsError(
                f"Antigravity would overwrite {shared} when migrating {legacy}. "
                "Merge the desired settings into the legacy file before setup."
            )
    return legacy


def installed_device(
    *,
    home: Path,
    codex_home: Path | None,
    claude_config_dir: Path | None,
    providers: Iterable[str] | None = None,
) -> str | None:
    """Read one unambiguous installed device identity for the active profiles.

    ``providers`` narrows discovery to the selected roots, so invalid content in an
    unselected provider cannot break a subset command.
    """
    selected = set(SUPPORTED_PROVIDERS) if providers is None else set(providers)
    if claude_config_dir is not None:
        claude_root = claude_config_dir.expanduser()
        if not claude_root.is_absolute() or claude_root == Path("/"):
            raise SettingsError("CLAUDE_CONFIG_DIR must be an absolute configuration directory")
        claude_config = claude_root.resolve(strict=False) / ".claude.json"
    else:
        claude_config = home.resolve() / ".claude.json"
    selected_codex_home = home / ".codex" if codex_home is None else codex_home.expanduser()
    if not selected_codex_home.is_absolute() or selected_codex_home == Path("/"):
        raise SettingsError("CODEX_HOME must be an absolute configuration directory")
    codex_config = selected_codex_home.resolve(strict=False) / "config.toml"
    candidates = set()
    for provider, path in (
        ("claude", claude_config),
        ("devin", home / ".config" / "devin" / "mcp_config.json"),
        ("agy", home / ".gemini" / "config" / "mcp_config.json"),
    ):
        if provider not in selected:
            continue
        if provider == "agy":
            path = _agy_config_path(home, path.name)
        servers = config_files._json_object(path).get("mcpServers")
        if servers is None:
            continue
        if not isinstance(servers, MutableMapping):
            raise SettingsError("installed Cross Agent Chat device identity is invalid")
        server = servers.get(SERVER_NAME)
        if server is not None:
            candidates.add(_installed_mcp_device(server, provider))

    codex_device = None
    if "codex" in selected and codex_config.exists():
        try:
            codex = tomlkit.parse(codex_config.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, TOMLKitError) as error:
            raise SettingsError("installed Cross Agent Chat device identity is invalid") from error
        raw_codex_servers = codex.get("mcp_servers")
        if raw_codex_servers is None:
            codex_device = None
        elif not isinstance(raw_codex_servers, MutableMapping):
            raise SettingsError("installed Cross Agent Chat device identity is invalid")
        else:
            codex_server = raw_codex_servers.get(SERVER_NAME)
            codex_device = (
                None if codex_server is None else _installed_mcp_device(codex_server, "codex")
            )

    if codex_device is not None:
        candidates.add(codex_device)
    if "grok" in selected:
        _, grok_servers = _toml_servers(_text(home / ".grok" / "config.toml"), "Grok")
        if SERVER_NAME in grok_servers:
            candidates.add(_installed_mcp_device(grok_servers[SERVER_NAME], "grok"))
    if len(candidates) > 1:
        raise SettingsError(
            "installed Cross Agent Chat device identity is ambiguous; pass --device"
        )
    return next(iter(candidates)) if candidates else None


def _profile_install_state(home: Path, codex_home: Path, claude_config_dir: Path | None) -> Path:
    profile_identity = json.dumps(
        {
            "claude_config_dir": None if claude_config_dir is None else str(claude_config_dir),
            "codex_home": str(codex_home),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    default_profile = claude_config_dir is None and codex_home == home / ".codex"
    install_name = (
        "install.json"
        if default_profile
        else f"install-{hashlib.sha256(profile_identity).hexdigest()[:16]}.json"
    )
    return home / ".config" / SERVER_NAME / install_name


def resolve_providers(
    *,
    home: Path,
    requested: Iterable[str] | None = None,
    codex_home: Path | None = None,
    claude_config_dir: Path | None = None,
    devin_global: bool = False,
) -> tuple[str, ...]:
    """Resolve the one selected-provider set for the public setup surface.

    A fresh install selects existing provider roots; an existing one keeps its
    recorded set, so an update never drops an integration. Explicit requests must
    name supported providers whose roots exist or are recorded, and only ever add.
    """
    resolved_home = home.resolve()
    if claude_config_dir is None:
        claude_root = None
    else:
        expanded = claude_config_dir.expanduser()
        if not expanded.is_absolute() or expanded == Path("/"):
            raise SettingsError("CLAUDE_CONFIG_DIR must be an absolute configuration directory")
        claude_root = expanded.resolve(strict=False)
    expanded_codex = resolved_home / ".codex" if codex_home is None else codex_home.expanduser()
    if not expanded_codex.is_absolute() or expanded_codex == Path("/"):
        raise SettingsError("CODEX_HOME must be an absolute configuration directory")
    selected_codex_home = expanded_codex.resolve(strict=False)
    install_state = _profile_install_state(resolved_home, selected_codex_home, claude_root)
    if install_state.is_symlink() or (install_state.exists() and not install_state.is_file()):
        raise SettingsError("Cross Agent Chat install state is invalid")
    recorded: tuple[str, ...] | None = (
        InstallState.recorded_providers(config_files._json_object(install_state))
        if install_state.is_file()
        else None
    )
    claude_config = (resolved_home if claude_root is None else claude_root) / ".claude.json"
    claude_settings_root = resolved_home / ".claude" if claude_root is None else claude_root
    devin_root = devin_profile_root(resolved_home)
    present = {
        "agy": (resolved_home / ".gemini" / "antigravity-cli").is_dir(),
        "claude": claude_settings_root.is_dir() or claude_config.is_file(),
        "codex": selected_codex_home.is_dir()
        or (selected_codex_home / "config.toml").is_file()
        or (selected_codex_home / "hooks.json").is_file(),
        "grok": (resolved_home / ".grok").is_dir(),
        "devin": devin_global
        and (
            devin_root.is_dir()
            or (devin_root / "mcp_config.json").is_file()
            or (devin_root / "config.json").is_file()
        ),
    }
    if requested is None:
        selected = (
            recorded
            if recorded is not None
            else tuple(provider for provider in SUPPORTED_PROVIDERS if present[provider])
        )
        if not selected:
            raise NoProviderRootsError(
                f"no supported provider configuration roots exist; {_MISSING_ROOT_REMEDY}"
            )
        return selected
    names = tuple(requested)
    if not names or any(name not in SUPPORTED_PROVIDERS for name in names):
        raise SettingsError(
            "provider selection is invalid; supported providers: " + ", ".join(SUPPORTED_PROVIDERS)
        )
    # Naming a provider on an existing install adds it to the ones already connected.
    kept = recorded or ()
    selected = tuple(p for p in SUPPORTED_PROVIDERS if p in names or p in kept)
    if "devin" in selected and not devin_global:
        raise SettingsError("provider devin is not enabled for this installation")
    absent = [
        provider
        for provider in selected
        if not present[provider] and (recorded is None or provider not in recorded)
    ]
    if absent:
        raise SettingsError(
            "provider configuration roots are absent: "
            + ", ".join(absent)
            + f"; {_MISSING_ROOT_REMEDY}"
        )
    return selected


class InstallState:
    """Where everything is installed, what it should contain, and what was recorded."""

    def __init__(
        self,
        *,
        home: Path,
        executable: Path,
        device: str,
        tailnet_address: str | None = None,
        codex_home: Path | None = None,
        claude_config_dir: Path | None = None,
        codex_native_queue: bool | None = None,
        devin_global: bool = False,
        providers: Iterable[str] | None = None,
    ) -> None:
        self.home = home.resolve()
        self.executable = executable if executable.is_absolute() else executable.absolute()
        self.device = valid_device(device)
        if claude_config_dir is not None:
            configured_claude_root = claude_config_dir.expanduser()
            if not configured_claude_root.is_absolute() or configured_claude_root == Path("/"):
                raise SettingsError("CLAUDE_CONFIG_DIR must be an absolute configuration directory")
            self.claude_config_dir: Path | None = configured_claude_root.resolve(strict=False)
        else:
            self.claude_config_dir = None
        configured_codex_home = (
            self.home / ".codex" if codex_home is None else codex_home.expanduser()
        )
        if not configured_codex_home.is_absolute() or configured_codex_home == Path("/"):
            raise SettingsError("CODEX_HOME must be an absolute configuration directory")
        self.codex_home = configured_codex_home.resolve(strict=False)
        self.tailnet_address = (
            None if tailnet_address is None else valid_tailnet_address(tailnet_address)
        )
        if providers is None:
            # Direct-fixture default: every provider root this profile manages. The public
            # surface passes an explicit set from resolve_providers instead.
            selected = ("claude", "codex") + (("devin",) if devin_global else ())
        else:
            names = tuple(providers)
            if not names or any(name not in SUPPORTED_PROVIDERS for name in names):
                raise SettingsError("provider selection is invalid")
            selected = tuple(provider for provider in SUPPORTED_PROVIDERS if provider in names)
        if "devin" in selected and not devin_global:
            raise SettingsError("provider devin requires the Devin global configuration")
        if codex_native_queue is not None and "codex" not in selected:
            raise SettingsError("the Codex native queue mode requires the codex provider")
        self.providers = selected
        self.codex_native_queue = codex_native_queue
        self.devin_global = devin_global
        self.state = self.home / ".local" / "state" / SERVER_NAME
        self.iterm2_bridge: bool | None = None
        self.bridge_marker = self.state / ITERM2_MARKER
        self.install_state = _profile_install_state(
            self.home, self.codex_home, self.claude_config_dir
        )
        self.cache = self.home / ".cache" / SERVER_NAME
        self.legacy_peers = self.state / "peers.json"
        if self.claude_config_dir is None:
            self.claude_settings = self.home / ".claude" / "settings.json"
            self.claude_config = self.home / ".claude.json"
        else:
            self.claude_settings = self.claude_config_dir / "settings.json"
            self.claude_config = self.claude_config_dir / ".claude.json"
        self.codex_config = self.codex_home / "config.toml"
        self.codex_hooks = self.codex_home / "hooks.json"
        self.agy_mcp = self.home / ".gemini" / "config" / "mcp_config.json"
        self.agy_hooks = self.agy_mcp.with_name("hooks.json")
        if "agy" in selected:
            self.agy_hooks = _agy_config_path(self.home, "hooks.json")
            self.agy_mcp = _agy_config_path(self.home, "mcp_config.json")
        self.grok_config = self.home / ".grok" / "config.toml"
        self.grok_hooks = self.home / ".grok" / "hooks" / f"{SERVER_NAME}.json"
        self.devin_mcp = devin_profile_root(self.home) / "mcp_config.json"
        self.devin_hooks: Path | None = (
            devin_profile_root(self.home) / "config.json" if "devin" in selected else None
        )
        self.launch_agent = self.home / "Library" / "LaunchAgents" / f"{LAUNCH_AGENT_LABEL}.plist"
        self.runtime_root = self.home / ".local" / "share" / f"{SERVER_NAME}-runtime"
        self.releases = self.runtime_root / "releases"
        self.current_runtime = self.runtime_root / "current"
        self.transactions = self.runtime_root / "transactions"
        self.install_lock = self.home / ".local" / "share" / f".{SERVER_NAME}-install.lock"
        self._lock_depth = 0

    @property
    def config_paths(self) -> tuple[Path, ...]:
        paths: list[Path] = []
        if "claude" in self.providers:
            paths += [self.claude_settings, self.claude_config]
        if "codex" in self.providers:
            paths += [self.codex_config, self.codex_hooks]
        paths += [self.launch_agent, self.install_state]
        if self.iterm2_bridge is not None or self.bridge_marker.exists():
            if self.bridge_marker.is_symlink():
                raise SettingsError("iTerm2 bridge setting must be a private regular file")
            paths.append(self.bridge_marker)
        if self.devin_hooks is not None:
            paths += [self.devin_mcp, self.devin_hooks]
        if "agy" in self.providers:
            paths += [self.agy_mcp, self.agy_hooks]
        if "grok" in self.providers:
            paths += [self.grok_config, self.grok_hooks]
        return tuple(paths)

    def _shared_configuration_paths(self) -> set[Path]:
        return set(self.config_paths) - {self.launch_agent, self.install_state, self.bridge_marker}

    def provider_root(self, provider: str) -> Path:
        if provider == "claude":
            return (
                self.home / ".claude" if self.claude_config_dir is None else self.claude_config_dir
            )
        if provider == "codex":
            return self.codex_home
        if provider == "agy":
            return self.home / ".gemini" / "antigravity-cli"
        if provider == "grok":
            return self.home / ".grok"
        if provider == "devin":
            return devin_profile_root(self.home)
        raise SettingsError("unsupported provider")

    def unconnected_providers(self) -> tuple[str, ...]:
        """Supported tools found on this Mac that this installation does not cover."""
        return tuple(
            provider
            for provider in SUPPORTED_PROVIDERS
            if provider not in self.providers and self.provider_root(provider).is_dir()
        )

    def plan(self, *, staged: bool = False) -> SetupPlan:
        """Read-only setup plan: selected roots and exact effects before any write."""
        self._reject_incompatible_shared_codex_config()
        destinations = self._configuration_destinations()
        self._payloads()
        roots = {provider: self.provider_root(provider) for provider in self.providers}
        effects = [
            "Selected provider roots: "
            + ", ".join(f"{provider} at {roots[provider]}" for provider in self.providers)
        ]
        if "claude" in self.providers:
            effects.append(
                "Claude: accept inbound cross-session messages, register the "
                "cross-agent-chat MCP server, and install owned session hooks."
            )
        if "codex" in self.providers:
            effects.append(
                "Codex: enable the hooks feature, install owned session and native "
                "helper hooks, and auto-approve only the chat_peers, chat_send, "
                "and chat_status tools."
            )
        if "agy" in self.providers:
            effects.append(
                "Antigravity CLI: register the three eager MCP tools and install inbox hooks."
            )
        if "grok" in self.providers:
            effects.append(
                "Grok CLI: register the cross-agent-chat MCP server and add its own hooks file."
            )
        if "devin" in self.providers:
            effects.append(
                "Devin: register the cross-agent-chat MCP server and install owned "
                "session, prompt, and tool-permission hooks."
            )
        effects.append(
            "Write a full local backup of each managed configuration file under "
            f"{self.cache / 'backups'} (backup files may contain secrets)."
        )
        if self.iterm2_bridge is True:
            effects.append("Enable iTerm2 pane identity and idle-agent wake cues on this Mac.")
        elif self.iterm2_bridge is False:
            effects.append("Disable iTerm2 pane identity and wake cues on this Mac.")
        if staged:
            effects.append(
                f"Install the runtime under {self.runtime_root} and repoint the "
                "cross-agent-chat entrypoint symlink."
            )
        effects.append(
            f"Restart the launchd broker {LAUNCH_AGENT_LABEL} (starts now and at login)."
        )
        return SetupPlan(
            providers=self.providers,
            roots=roots,
            managed_paths=tuple(destinations),
            effects=tuple(effects),
        )

    def _validate_runtime_roots(self) -> None:
        for root in (self.runtime_root, self.releases, self.transactions):
            if root.is_symlink():
                raise SettingsError("runtime ownership is invalid")
            if root.exists() and not root.resolve(strict=True).is_relative_to(self.home):
                raise SettingsError("runtime ownership is invalid")

    def _managed_root(self, path: Path) -> Path | None:
        resolved = path.resolve(strict=False)
        roots: tuple[Path, ...] = (self.codex_home, self.home)
        if self.claude_config_dir is not None:
            roots = (*roots, self.claude_config_dir)
        for root in sorted(roots, key=lambda item: len(item.parts), reverse=True):
            if resolved.is_relative_to(root):
                return root
        return None

    def _codex_native_queue_enabled(self) -> bool:
        if self.codex_native_queue is not None:
            return self.codex_native_queue
        try:
            hooks = config_files._json_object(self.codex_hooks)
        except SettingsError:
            return False
        raw_hooks = hooks.get("hooks")
        if not isinstance(raw_hooks, dict):
            return False
        session_start = raw_hooks.get("SessionStart")
        if not isinstance(session_start, list):
            return False
        owned = [item for item in session_start if _owned_hook(item)]
        return len(owned) == 1 and _owned_hook_native_queue(owned[0])

    def _ensure_durable_parent(self, parent: Path) -> None:
        resolved = parent.resolve(strict=False)
        root = self._managed_root(resolved)
        if root is None:
            raise SettingsError("managed path parent escapes home and active configuration roots")
        if not root.exists():
            root.mkdir(parents=True, mode=0o700, exist_ok=True)
        current = root
        for part in resolved.relative_to(root).parts:
            current /= part
            if current.exists():
                if not current.is_dir():
                    raise SettingsError("managed path parent is invalid")
            else:
                current.mkdir(mode=0o700, exist_ok=True)
                if not current.is_dir():
                    raise SettingsError("managed path parent is invalid")
                config_files._fsync_directory(current.parent)
        current = resolved
        while True:
            config_files._fsync_directory(current)
            if current == root:
                return
            current = current.parent

    @contextmanager
    def _exclusive_lock(self) -> Iterator[None]:
        if self._lock_depth > 0:
            self._lock_depth += 1
            try:
                yield
            finally:
                self._lock_depth -= 1
            return
        local_root = self.home / ".local"
        share_root = local_root / "share"
        try:
            self._ensure_durable_parent(share_root)
        except SettingsError as error:
            raise SettingsError("install lock ownership is invalid") from error
        if not share_root.resolve(strict=True).is_relative_to(self.home.resolve(strict=True)):
            raise SettingsError("install lock ownership is invalid")
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        descriptor = os.open(self.install_lock, flags, 0o600)
        try:
            os.fchmod(descriptor, 0o600)
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            self._lock_depth = 1
            try:
                yield
            finally:
                self._lock_depth = 0
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def _install_metadata(
        self,
        settings: dict[str, object],
        stable_entrypoint: Path | None = None,
    ) -> dict[str, object]:
        if self.install_state.exists():
            metadata = config_files._json_object(self.install_state)
            previous = metadata.get("claude_cross_session_inbound")
            hooks_feature = metadata.get("codex_hooks_feature")
            stable_relative = metadata.get("stable_entrypoint")
            if (
                metadata.get("schema_version") not in {1, 2, 3, 4, 5}
                or not isinstance(previous, dict)
                or set(previous) != {"present", "value"}
                or not isinstance(previous.get("present"), bool)
                or (previous.get("present") is False and previous.get("value") is not None)
            ):
                raise SettingsError("Cross Agent Chat install state is invalid")
            if metadata.get("schema_version") in {4, 5}:
                self._validate_hooks_feature_snapshot(hooks_feature)
            managed: list[Path]
            if metadata["schema_version"] == 1:
                if set(metadata) != {"schema_version", "claude_cross_session_inbound"}:
                    raise SettingsError("Cross Agent Chat install state is invalid")
                try:
                    stable = self._validate_stable_entrypoint(self.executable)
                except SettingsError:
                    stable = self._validate_stable_entrypoint(
                        self.home / ".local" / "bin" / SERVER_NAME
                    )
                managed = [stable]
            elif metadata["schema_version"] == 2:
                if (
                    set(metadata)
                    != {"schema_version", "claude_cross_session_inbound", "stable_entrypoint"}
                    or not isinstance(stable_relative, str)
                    or Path(stable_relative).is_absolute()
                    or ".." in Path(stable_relative).parts
                    or Path(stable_relative).name != SERVER_NAME
                ):
                    raise SettingsError("Cross Agent Chat install state is invalid")
                try:
                    stable = self._validate_stable_entrypoint(self.home / stable_relative)
                except SettingsError as error:
                    raise SettingsError("Cross Agent Chat install state is invalid") from error
                managed = [stable]
            else:
                raw_managed = metadata.get("managed_entrypoints")
                expected_fields = {
                    "schema_version",
                    "claude_cross_session_inbound",
                    "stable_entrypoint",
                    "managed_entrypoints",
                }
                if metadata["schema_version"] in {4, 5}:
                    expected_fields.add("provider_paths")
                    expected_fields.add("codex_hooks_feature")
                if metadata["schema_version"] == 5:
                    expected_fields.add("providers")
                if (
                    set(metadata) != expected_fields
                    or not isinstance(stable_relative, str)
                    or not isinstance(raw_managed, list)
                    or not raw_managed
                    or not all(isinstance(item, str) for item in raw_managed)
                ):
                    raise SettingsError("Cross Agent Chat install state is invalid")
                try:
                    managed = [
                        self._validate_stable_entrypoint(self.home / cast(str, item))
                        for item in raw_managed
                    ]
                    stable = self._validate_stable_entrypoint(self.home / stable_relative)
                except SettingsError as error:
                    raise SettingsError("Cross Agent Chat install state is invalid") from error
                if stable not in managed:
                    raise SettingsError("Cross Agent Chat install state is invalid")
                if metadata["schema_version"] in {4, 5}:
                    recorded_paths = self._metadata_provider_paths(metadata)
                    assert recorded_paths is not None
                    self._require_recorded_provider_paths(recorded_paths)
            if stable_entrypoint is not None:
                stable = self._validate_stable_entrypoint(stable_entrypoint)
            if stable not in managed:
                managed.append(stable)
            # A provider connected now has its own earlier settings to give back one day.
            added = set(self.providers) - set(self.recorded_providers(metadata))
            if "claude" in added:
                previous = self._prior_claude_cross_session_inbound(settings)
            return {
                "schema_version": 5,
                "claude_cross_session_inbound": previous,
                "stable_entrypoint": str(stable.relative_to(self.home)),
                "managed_entrypoints": [
                    str(path.relative_to(self.home)) for path in dict.fromkeys(managed)
                ],
                "provider_paths": self._provider_paths(),
                "providers": list(self.providers),
                "codex_hooks_feature": (
                    self._validate_hooks_feature_snapshot(hooks_feature)
                    if metadata["schema_version"] in {4, 5} and "codex" not in added
                    else self._prior_codex_hooks_feature()
                ),
            }
        previous = self._prior_claude_cross_session_inbound(settings)
        try:
            stable = self._validate_stable_entrypoint(self.executable)
        except SettingsError:
            stable = self._validate_stable_entrypoint(self.home / ".local" / "bin" / SERVER_NAME)
        return {
            "schema_version": 5,
            "claude_cross_session_inbound": previous,
            "stable_entrypoint": str(stable.relative_to(self.home)),
            "managed_entrypoints": [str(stable.relative_to(self.home))],
            "provider_paths": self._provider_paths(),
            "providers": list(self.providers),
            "codex_hooks_feature": self._prior_codex_hooks_feature(),
        }

    def _provider_paths(self) -> dict[str, str]:
        paths: dict[str, str] = {}
        if "claude" in self.providers:
            paths["claude_settings"] = str(self.claude_settings.resolve(strict=False))
            paths["claude_config"] = str(self.claude_config.resolve(strict=False))
        if "codex" in self.providers:
            paths["codex_config"] = str(self.codex_config.resolve(strict=False))
            paths["codex_hooks"] = str(self.codex_hooks.resolve(strict=False))
        if self.devin_hooks is not None:
            paths["devin_mcp"] = str(self.devin_mcp.resolve(strict=False))
            paths["devin_hooks"] = str(self.devin_hooks.resolve(strict=False))
        if "agy" in self.providers:
            # A legacy regular file and its future provider-managed symlink
            # are the same installation surface across agy's first restart.
            shared = self.home / ".gemini" / "config"
            paths["agy_mcp"] = str((shared / "mcp_config.json").resolve(strict=False))
            paths["agy_hooks"] = str((shared / "hooks.json").resolve(strict=False))
        if "grok" in self.providers:
            paths["grok_config"] = str(self.grok_config.resolve(strict=False))
            paths["grok_hooks"] = str(self.grok_hooks.resolve(strict=False))
        return paths

    def _require_recorded_provider_paths(self, recorded: dict[str, str]) -> None:
        current = self._provider_paths()
        if any(name not in current or current[name] != value for name, value in recorded.items()):
            raise SettingsError("provider configuration ownership changed")

    @staticmethod
    def _providers_for_paths(paths: dict[str, str]) -> tuple[str, ...]:
        remaining = set(paths)
        providers: list[str] = []
        for provider, names in _PROVIDER_PATH_NAMES.items():
            owned = set(names)
            if remaining & owned:
                if not owned <= remaining:
                    raise SettingsError("Cross Agent Chat install state is invalid")
                providers.append(provider)
                remaining -= owned
        if remaining or not providers:
            raise SettingsError("Cross Agent Chat install state is invalid")
        return tuple(providers)

    @staticmethod
    def _metadata_providers(metadata: dict[str, object]) -> tuple[str, ...]:
        raw = metadata.get("providers")
        if (
            not isinstance(raw, list)
            or not raw
            or not all(isinstance(item, str) for item in raw)
            or any(item not in SUPPORTED_PROVIDERS for item in raw)
            or len(set(raw)) != len(raw)
        ):
            raise SettingsError("Cross Agent Chat install state is invalid")
        return tuple(provider for provider in SUPPORTED_PROVIDERS if provider in raw)

    @staticmethod
    def recorded_providers(metadata: dict[str, object]) -> tuple[str, ...]:
        """Return the provider set established by one install-state record."""
        schema_version = metadata.get("schema_version")
        if schema_version in {1, 2, 3}:
            return ("claude", "codex")
        if schema_version == 4:
            paths = InstallState._metadata_provider_paths(metadata)
            assert paths is not None
            return InstallState._providers_for_paths(paths)
        if schema_version == 5:
            providers = InstallState._metadata_providers(metadata)
            paths = InstallState._metadata_provider_paths(metadata)
            assert paths is not None
            if providers != InstallState._providers_for_paths(paths):
                raise SettingsError("Cross Agent Chat install state is invalid")
            return providers
        raise SettingsError("Cross Agent Chat install state is invalid")

    @staticmethod
    def _metadata_provider_paths(metadata: dict[str, object]) -> dict[str, str] | None:
        schema_version = metadata.get("schema_version")
        if schema_version in {1, 2, 3}:
            return None
        if schema_version not in {4, 5}:
            raise SettingsError("Cross Agent Chat install state is invalid")
        allowed_names = {name for names in _PROVIDER_PATH_NAMES.values() for name in names}
        raw_paths = metadata.get("provider_paths")
        if schema_version == 4:
            names = {"claude_settings", "claude_config", "codex_config", "codex_hooks"}
            valid = isinstance(raw_paths, dict) and names <= set(raw_paths) <= allowed_names
        else:
            providers = InstallState._metadata_providers(metadata)
            required = {name for provider in providers for name in _PROVIDER_PATH_NAMES[provider]}
            valid = isinstance(raw_paths, dict) and set(raw_paths) == required
        if not valid:
            raise SettingsError("Cross Agent Chat install state is invalid")
        paths = cast(dict[str, object], raw_paths)
        if not all(isinstance(paths[name], str) for name in paths):
            raise SettingsError("Cross Agent Chat install state is invalid")
        if any(
            not Path(cast(str, paths[name])).is_absolute()
            or os.path.normpath(cast(str, paths[name])) != paths[name]
            for name in paths
        ):
            raise SettingsError("Cross Agent Chat install state is invalid")
        return {name: cast(str, paths[name]) for name in paths}

    def _remaining_profile_metadata(self) -> list[dict[str, object]]:
        if not self.install_state.parent.exists():
            return []
        records: list[dict[str, object]] = []
        for candidate in self.install_state.parent.glob("install*.json"):
            if candidate == self.install_state:
                continue
            if candidate.is_symlink() or not candidate.is_file():
                raise SettingsError("remaining Cross Agent Chat install state is invalid")
            metadata = config_files._json_object(candidate)
            paths = self._metadata_provider_paths(metadata)
            if paths is not None:
                managed_entrypoints = metadata.get("managed_entrypoints")
                expected = {
                    "schema_version",
                    "claude_cross_session_inbound",
                    "stable_entrypoint",
                    "managed_entrypoints",
                    "provider_paths",
                    "codex_hooks_feature",
                }
                if metadata.get("schema_version") == 5:
                    expected.add("providers")
                if (
                    set(metadata) != expected
                    or not isinstance(metadata.get("stable_entrypoint"), str)
                    or not isinstance(managed_entrypoints, list)
                    or not all(isinstance(item, str) for item in managed_entrypoints)
                ):
                    raise SettingsError("remaining Cross Agent Chat install state is invalid")
                previous = metadata.get("claude_cross_session_inbound")
                if (
                    not isinstance(previous, dict)
                    or set(previous) != {"present", "value"}
                    or not isinstance(previous.get("present"), bool)
                    or (previous.get("present") is False and previous.get("value") is not None)
                ):
                    raise SettingsError("remaining Cross Agent Chat install state is invalid")
                self._validate_hooks_feature_snapshot(metadata.get("codex_hooks_feature"))
            records.append(metadata)
        return records

    def _reject_incompatible_shared_codex_config(self) -> None:
        if "codex" not in self.providers:
            return
        current = self._provider_paths()
        for metadata in self._remaining_profile_metadata():
            paths = self._metadata_provider_paths(metadata)
            if paths is None:
                continue
            shares_config = paths.get("codex_config") == current["codex_config"]
            shares_hooks = paths.get("codex_hooks") == current["codex_hooks"]
            if shares_config != shares_hooks:
                raise SettingsError(
                    "Codex config.toml and hooks.json must share the same profile ownership"
                )

    def _prior_claude_cross_session_inbound(self, settings: dict[str, object]) -> dict[str, object]:
        if "claude" not in self.providers:
            return {"present": False, "value": None}
        claude_settings = self._provider_paths()["claude_settings"]
        for metadata in self._remaining_profile_metadata():
            paths = self._metadata_provider_paths(metadata)
            if paths is None or paths.get("claude_settings") != claude_settings:
                continue
            previous = metadata.get("claude_cross_session_inbound")
            if (
                not isinstance(previous, dict)
                or set(previous) != {"present", "value"}
                or not isinstance(previous.get("present"), bool)
                or (previous.get("present") is False and previous.get("value") is not None)
            ):
                raise SettingsError("Cross Agent Chat install state is invalid")
            return cast(dict[str, object], previous)
        present = "crossSessionInbound" in settings
        return {
            "present": present,
            "value": settings.get("crossSessionInbound") if present else None,
        }

    def _validate_hooks_feature_snapshot(self, value: object) -> dict[str, object]:
        if (
            not isinstance(value, dict)
            or set(value) != {"present", "value"}
            or not isinstance(value.get("present"), bool)
            or (value.get("present") is False and value.get("value") is not None)
            or (value.get("present") is True and not isinstance(value.get("value"), bool))
        ):
            raise SettingsError("Cross Agent Chat install state is invalid")
        return cast(dict[str, object], value)

    def _prior_codex_hooks_feature(self) -> dict[str, object]:
        if "codex" not in self.providers:
            return {"present": False, "value": None}
        codex_config = self._provider_paths()["codex_config"]
        for metadata in self._remaining_profile_metadata():
            paths = self._metadata_provider_paths(metadata)
            if paths is None or paths.get("codex_config") != codex_config:
                continue
            return self._validate_hooks_feature_snapshot(metadata.get("codex_hooks_feature"))
        text = self._codex_config_text()
        if text is None:
            return {"present": False, "value": None}
        try:
            document = tomlkit.parse(text)
        except TOMLKitError as error:
            raise SettingsError("Codex config.toml is invalid") from error
        features = document.get("features")
        if not isinstance(features, MutableMapping) or "hooks" not in features:
            return {"present": False, "value": None}
        value = features["hooks"]
        if not isinstance(value, bool):
            return {"present": False, "value": None}
        return {"present": True, "value": value}

    def _launch_agent_payload(self) -> bytes:
        payload: dict[str, object] = {
            "Label": LAUNCH_AGENT_LABEL,
            "ProgramArguments": [str(self.executable), "_broker"],
            "RunAtLoad": True,
            "KeepAlive": True,
            "ProcessType": "Standard",
            "EnvironmentVariables": {
                # launchd's default PATH omits owner-selected CLI bindings.
                # Use the same installed command front door as native sessions.
                "PATH": (
                    f"{self.home / '.local/bin'}:/usr/local/bin:/opt/homebrew/bin:"
                    "/usr/bin:/bin:/usr/sbin:/sbin"
                ),
            },
        }
        if self.tailnet_address is not None:
            cast(dict[str, str], payload["EnvironmentVariables"])[
                "CROSS_AGENT_CHAT_TAILNET_ADDRESS"
            ] = self.tailnet_address
        return plistlib.dumps(payload, sort_keys=True)

    def _grok_server(self) -> dict[str, object]:
        return {
            "command": str(self.executable),
            "args": ["_mcp", "--provider", "grok", "--device", self.device],
        }

    def _codex_config_text(self) -> str | None:
        if not self.codex_config.exists():
            return None
        try:
            return self.codex_config.read_text(encoding="utf-8")
        except UnicodeDecodeError as error:
            raise SettingsError(f"Codex config.toml is invalid: {self.codex_config}") from error

    def _json_mcp_configs(self) -> Iterator[tuple[str, str, Path]]:
        for provider, name, path in (
            ("claude", "claude_config", self.claude_config),
            ("devin", "devin_mcp", self.devin_mcp),
            ("agy", "agy_mcp", self.agy_mcp),
        ):
            if provider in self.providers:
                yield provider, name, path

    def _payloads(self, stable_entrypoint: Path | None = None) -> dict[Path, bytes]:
        claude_settings = (
            config_files._json_object(self.claude_settings) if "claude" in self.providers else {}
        )
        install_metadata = self._install_metadata(claude_settings, stable_entrypoint)
        payloads: dict[Path, bytes] = {}
        if "claude" in self.providers:
            claude_settings["crossSessionInbound"] = "accept"
            for event in ("SessionStart", "SessionEnd", "UserPromptSubmit", "PostToolUse", "Stop"):
                _merge_hook(
                    claude_settings,
                    event,
                    _hook_group(self.executable, "claude", self.device, event),
                )

            payloads[self.claude_settings] = _json_bytes(claude_settings)

        for provider, _, path in self._json_mcp_configs():
            config = config_files._json_object(path)
            servers = config.get("mcpServers")
            if servers is None:
                servers = {}
                config["mcpServers"] = servers
            if not isinstance(servers, dict):
                raise SettingsError(f"{provider.title()} mcpServers must be an object")
            if provider == "agy" and SERVER_NAME in servers:
                _installed_mcp_device(servers[SERVER_NAME], provider)
            servers[SERVER_NAME] = _mcp_route(self.executable, provider, self.device)
            payloads[path] = _json_bytes(config)

        if "agy" in self.providers:
            hooks = config_files._json_object(self.agy_hooks)
            expected = _agy_hook_group(self.executable, self.device)
            if SERVER_NAME in hooks and hooks[SERVER_NAME] != expected:
                previous = config_files._json_object(self.agy_mcp).get("mcpServers")
                prior = previous.get(SERVER_NAME) if isinstance(previous, dict) else None
                if not isinstance(prior, dict) or hooks[SERVER_NAME] != _agy_hook_group(
                    Path(str(prior.get("command"))), _installed_mcp_device(prior, "agy")
                ):
                    raise SettingsError("Antigravity hook group cross-agent-chat is already in use")
            hooks[SERVER_NAME] = expected
            payloads[self.agy_hooks] = _json_bytes(hooks)

        if "grok" in self.providers:
            payloads[self.grok_config] = _grok_config(
                _text(self.grok_config), self._grok_server()
            ).encode()
            grok_hooks = config_files._json_object(self.grok_hooks)
            for event in GROK_HOOK_OPERATIONS:
                _merge_hook(
                    grok_hooks, event, _hook_group(self.executable, "grok", self.device, event)
                )
            payloads[self.grok_hooks] = _json_bytes(grok_hooks)

        if "codex" in self.providers:
            codex_hooks = config_files._json_object(self.codex_hooks)
            codex_native_queue = self._codex_native_queue_enabled()
            for event in ("SessionStart", "SessionEnd", "Stop"):
                _merge_hook(
                    codex_hooks,
                    event,
                    _hook_group(
                        self.executable,
                        "codex",
                        self.device,
                        event,
                        codex_native_queue=codex_native_queue,
                    ),
                )
            _merge_native_helper_hooks(codex_hooks, self.executable, self.device)
            raw_hook_map = codex_hooks.get("hooks")
            if not isinstance(raw_hook_map, dict):
                raise SettingsError("Codex hooks must be an object")
            for event in ("SessionStart", "SessionEnd", "Stop"):
                groups = cast(dict[str, object], raw_hook_map).get(event)
                if not isinstance(groups, list):
                    raise SettingsError(f"Codex hook {event} must be a list")
                indices = [index for index, item in enumerate(groups) if _owned_hook(item)]
                if len(indices) != 1:
                    raise SettingsError(f"Codex hook {event} ownership is ambiguous")

            codex_text = self._codex_config_text() or ""
            codex_text = _strip_owned_toml_block(codex_text)
            codex_text = _retain_matching_owned_command_hook_trust(
                codex_text,
                codex_hooks,
                self.codex_hooks,
                self.executable,
                self.device,
                codex_native_queue=codex_native_queue,
            ).rstrip()
            codex_text = _remove_owned_codex_tool_approval_overrides(codex_text).rstrip()
            codex_text = _enable_hooks_feature(codex_text).rstrip() + "\n\n"
            codex_text += _codex_owned_toml(
                self.executable,
                self.device,
                codex_native_queue=codex_native_queue,
            )
            payloads[self.codex_config] = codex_text.encode()
            payloads[self.codex_hooks] = _json_bytes(codex_hooks)

        payloads[self.launch_agent] = self._launch_agent_payload()
        if self.iterm2_bridge is not None:
            if self.iterm2_bridge and importlib.util.find_spec("iterm2") is None:
                raise SettingsError(
                    "The bridge requires the optional iterm2 package in this runtime. "
                    "Use install.sh --enable-iterm2-bridge or install cross-agent-chat[iterm2]."
                )
            payloads[self.bridge_marker] = b"1\n" if self.iterm2_bridge else b"0\n"
        payloads[self.install_state] = _json_bytes(install_metadata)

        if self.devin_hooks is not None:
            devin_hooks_document = config_files._json_object(self.devin_hooks)
            raw_hooks = devin_hooks_document.get("hooks")
            if raw_hooks is None:
                devin_hooks: dict[str, object] = {}
                devin_hooks_document["hooks"] = devin_hooks
            elif isinstance(raw_hooks, dict):
                devin_hooks = cast(dict[str, object], raw_hooks)
            else:
                raise SettingsError("Devin hooks must be an object")
            for event in DEVIN_HOOK_EVENTS:
                _merge_devin_hook(
                    devin_hooks,
                    event,
                    _hook_group(self.executable, "devin", self.device, event),
                )
            payloads[self.devin_hooks] = _json_bytes(devin_hooks_document)
        return payloads

    def _backup(self, originals: dict[Path, PathSnapshot]) -> Path:
        root = self.home / ".cache" / SERVER_NAME / "backups"
        ensure_private_dir(root)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        destination = root / f"{stamp}-{uuid4().hex[:8]}"
        ensure_private_dir(destination)
        manifest: dict[str, object] = {
            self._backup_key(path): _snapshot_json(snapshot) for path, snapshot in originals.items()
        }
        config_files._atomic_write(destination / "manifest.json", _json_bytes(manifest))
        config_files._fsync_directory(root)
        config_files._fsync_directory(root.parent)
        config_files._fsync_directory(root.parent.parent)
        config_files._fsync_directory(self.home)
        return destination

    def _backup_key(self, path: Path) -> str:
        if self.claude_config_dir is not None and path.is_relative_to(self.claude_config_dir):
            return f"CLAUDE_CONFIG_DIR/{path.relative_to(self.claude_config_dir)}"
        if path.is_relative_to(self.home):
            return str(path.relative_to(self.home))
        if path.is_relative_to(self.codex_home):
            return f"CODEX_HOME/{path.relative_to(self.codex_home)}"
        raise SettingsError("backup path is outside active configuration roots")

    def _configuration_destinations(self) -> dict[Path, Path]:
        destinations: dict[Path, Path] = {}
        for path in self.config_paths:
            try:
                destination = path.resolve(strict=False)
                if (
                    "agy" in self.providers
                    and path in (self.agy_hooks, self.agy_mcp)
                    and destination != _agy_config_path(self.home, path.name).resolve(strict=False)
                ):
                    raise ConfigurationChangedError("Antigravity configuration moved during setup")
            except (OSError, RuntimeError) as error:
                raise SettingsError(f"managed configuration path is invalid: {path}") from error
            if self._managed_root(destination) is None:
                raise SettingsError(
                    f"managed configuration path escapes home and active roots: {path}"
                )
            destinations[path] = destination
        return destinations

    def _prepare_setup(self, stable_entrypoint: Path | None = None) -> PreparedSetup:
        self._reject_incompatible_shared_codex_config()
        last_error: OSError | None = None
        for attempt in range(5):
            try:
                destinations = self._configuration_destinations()
                originals: dict[Path, PathSnapshot] = {}
                for path, destination in destinations.items():
                    if path.is_symlink():
                        originals[path] = _snapshot_path(path)
                    originals[destination] = _snapshot_path(destination)
                originals[self.legacy_peers] = _snapshot_path(self.legacy_peers)
                payloads = self._payloads(stable_entrypoint)
                stable = self._configuration_destinations() == destinations and all(
                    _snapshot_path(original.path) == original for original in originals.values()
                )
            except OSError as error:
                last_error = error
                stable = False
            if stable:
                break
            if attempt < 4:
                time.sleep(0.05)
        else:
            raise ConfigurationChangedError(
                "provider configuration kept changing during setup"
            ) from last_error
        backup = self._backup(originals)
        return PreparedSetup(
            payloads=payloads,
            destinations=destinations,
            originals=originals,
            backup=backup,
        )

    def _setup_candidates(self, transaction: PreparedSetup) -> dict[Path, PathSnapshot]:
        candidates = dict(transaction.originals)
        shared_paths = self._shared_configuration_paths()
        for path, payload in transaction.payloads.items():
            destination = transaction.destinations[path]
            original = transaction.originals[destination]
            shared = path in shared_paths
            mode = _safe_shared_mode(original.mode) if shared and original.kind == "file" else 0o600
            candidates[destination] = PathSnapshot(
                path=destination, kind="file", payload=payload, mode=mode
            )
        candidates[self.legacy_peers] = PathSnapshot(path=self.legacy_peers, kind="absent")
        return candidates

    def _validate_stable_entrypoint(self, stable_entrypoint: Path) -> Path:
        if not stable_entrypoint.is_absolute() or stable_entrypoint.name != SERVER_NAME:
            raise SettingsError("stable entrypoint is invalid")
        parent = stable_entrypoint.parent.resolve(strict=False)
        runtime_root = self.runtime_root.resolve(strict=False)
        if not parent.is_relative_to(self.home) or parent.is_relative_to(runtime_root):
            raise SettingsError("stable entrypoint must be owner-local")
        canonical = parent / SERVER_NAME
        _snapshot_path(canonical)
        return canonical

    def verify_configuration(self) -> bool:
        try:
            if self.bridge_marker.exists() or self.bridge_marker.is_symlink():
                require_private_file(self.bridge_marker)
                marker = self.bridge_marker.read_bytes()
                if marker not in {b"0\n", b"1\n"}:
                    return False
                if marker == b"1\n" and importlib.util.find_spec("iterm2") is None:
                    return False
            for provider, _, path in self._json_mcp_configs():
                servers = config_files._json_object(path).get("mcpServers")
                if not isinstance(servers, dict) or servers.get(SERVER_NAME) != _mcp_route(
                    self.executable, provider, self.device
                ):
                    return False
            settings = (
                config_files._json_object(self.claude_settings)
                if "claude" in self.providers
                else {}
            )
            hook_expectations: list[tuple[dict[str, object], str, tuple[str, ...], bool]] = []
            if "claude" in self.providers:
                if settings.get("crossSessionInbound") != "accept":
                    return False
                hook_expectations.append(
                    (
                        settings,
                        "claude",
                        ("SessionStart", "SessionEnd", "UserPromptSubmit", "PostToolUse", "Stop"),
                        False,
                    )
                )
            native_hooks: dict[str, object] | None = None
            if "codex" in self.providers:
                codex_hooks = config_files._json_object(self.codex_hooks)
                codex_text = self._codex_config_text()
                if codex_text is None:
                    return False
                parsed_codex: object = tomllib.loads(codex_text)
                if not isinstance(parsed_codex, dict):
                    return False
                features = parsed_codex.get("features")
                if not isinstance(features, dict) or features.get("hooks") is not True:
                    return False
                codex_servers = parsed_codex.get("mcp_servers")
                if not isinstance(codex_servers, dict):
                    return False
                codex_server = codex_servers.get(SERVER_NAME)
                if not isinstance(codex_server, dict):
                    return False
                if codex_server.get("command") != str(self.executable) or codex_server.get(
                    "args"
                ) != ["_mcp", "--provider", "codex", "--device", self.device]:
                    return False
                if codex_server.get("default_tools_approval_mode") != "approve":
                    return False
                codex_tools = codex_server.get("tools")
                if codex_tools is not None:
                    if not isinstance(codex_tools, dict):
                        return False
                    for name in OWNED_MCP_TOOLS:
                        tool = codex_tools.get(name)
                        if not isinstance(tool, dict):
                            continue
                        if tool.get("approval_mode", "approve") != "approve":
                            return False
                if OWNED_TOML_START not in codex_text or OWNED_TOML_END not in codex_text:
                    return False
                hook_expectations.append(
                    (
                        codex_hooks,
                        "codex",
                        ("SessionStart", "SessionEnd", "Stop"),
                        self._codex_native_queue_enabled(),
                    )
                )
                raw_native_hooks = codex_hooks.get("hooks")
                if not isinstance(raw_native_hooks, dict):
                    return False
                if (
                    raw_native_hooks.get("UserPromptSubmit") is None
                    or raw_native_hooks.get("PostToolUse") is None
                ):
                    return False
                native_hooks = cast(dict[str, object], raw_native_hooks)
            launch_agent = plistlib.loads(self.launch_agent.read_bytes())
            expected_launch_agent: dict[str, object] = plistlib.loads(self._launch_agent_payload())
            if launch_agent != expected_launch_agent:
                # The address is an optional startup hint. An installation made
                # without it remains valid when discovery later knows the address.
                # Only the address hint is optional; losing the selected CLI
                # PATH can silently bind the disconnected macOS GUI backend.
                cast(dict[str, str], expected_launch_agent["EnvironmentVariables"]).pop(
                    "CROSS_AGENT_CHAT_TAILNET_ADDRESS", None
                )
                if launch_agent != expected_launch_agent:
                    return False
            self._install_metadata(settings)
            if "grok" in self.providers:
                _, grok_servers = _toml_servers(_text(self.grok_config), "Grok")
                entry = grok_servers.get(SERVER_NAME)
                if not isinstance(entry, MutableMapping) or any(
                    entry.get(key) != value for key, value in self._grok_server().items()
                ):
                    return False
                hook_expectations.append(
                    (
                        config_files._json_object(self.grok_hooks),
                        "grok",
                        tuple(GROK_HOOK_OPERATIONS),
                        False,
                    )
                )
            for config, provider, events, native_queue in hook_expectations:
                raw_hooks = config.get("hooks")
                if not isinstance(raw_hooks, dict):
                    return False
                for event in events:
                    groups = raw_hooks.get(event)
                    if not isinstance(groups, list):
                        return False
                    owned = [item for item in groups if _owned_hook(item)]
                    if owned != [
                        _hook_group(
                            self.executable,
                            provider,
                            self.device,
                            event,
                            codex_native_queue=native_queue,
                        )
                    ]:
                        return False
            if "agy" in self.providers and config_files._json_object(self.agy_hooks).get(
                SERVER_NAME
            ) != _agy_hook_group(self.executable, self.device):
                return False
            if self.devin_hooks is not None:
                devin_hooks_document = config_files._json_object(self.devin_hooks)
                raw_hooks = devin_hooks_document.get("hooks")
                if not isinstance(raw_hooks, dict):
                    return False
                devin_hooks = cast(dict[str, object], raw_hooks)
                for event in DEVIN_HOOK_EVENTS:
                    groups = devin_hooks.get(event)
                    if not isinstance(groups, list) or [
                        item for item in groups if _owned_hook(item)
                    ] != [_hook_group(self.executable, "devin", self.device, event)]:
                        return False
            if native_hooks is not None:
                startup = [
                    item
                    for item in cast(list[object], native_hooks["UserPromptSubmit"])
                    if _owned_hook(item)
                ]
                post = [
                    item
                    for item in cast(list[object], native_hooks["PostToolUse"])
                    if _owned_hook(item)
                ]
                if not (
                    startup == [_native_helper_startup_hook_group(self.executable, self.device)]
                    and post
                    == [
                        native_helper_create_hook_group(),
                        native_helper_dispatch_hook_group(),
                        _hook_group(self.executable, "codex", self.device, "PostToolUse"),
                    ]
                ):
                    return False
            return True
        except (
            OSError,
            plistlib.InvalidFileException,
            SettingsError,
            RuntimeError,
            tomllib.TOMLDecodeError,
        ):
            return False
