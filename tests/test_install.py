from __future__ import annotations

import json
import os
import plistlib
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
import tomllib
from collections.abc import MutableMapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import cast
from unittest.mock import patch
from uuid import uuid4

import pytest
import tomlkit
from tomlkit.exceptions import TOMLKitError

from cross_agent_chat import __version__, cli, runtime
from cross_agent_chat.cli import parser
from cross_agent_chat.codex import CodexCourier
from cross_agent_chat.core import ChatError, Registry, Route
from cross_agent_chat.install import (
    BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS,
    BROKER_HEALTH_WAIT_SECONDS,
    OWNED_TOML_START,
    REGISTRATION_HOOK_TIMEOUT_SECONDS,
    BrokerService,
    ConfigurationChangedError,
    Installer,
    InstallReport,
    PathSnapshot,
    SettingsError,
    SetupRollbackError,
    _hook_command,
    _hook_event_name,
    _hook_group,
    _hook_timeout,
    _hook_trust_hash,
    _owned_hook,
    _owned_hook_native_queue,
    _package_tree_digest,
    _process_identity_digest,
    _restore_path,
    _snapshot_path,
    discover_executable,
    installed_device,
)
from cross_agent_chat.native_helper import (
    native_helper_create_hook_group,
)


def test_codex_session_start_keeps_provider_hook_output() -> None:
    command = _hook_command(Path("/opt/cross-agent-chat"), "codex", "studio", "SessionStart")

    assert command.endswith('--pid "$PPID"')
    assert ">/dev/null" not in command


def test_claude_session_start_preserves_inbox_hook_output() -> None:
    command = _hook_command(Path("/opt/cross-agent-chat"), "claude", "studio", "SessionStart")

    assert command.endswith('--pid "$PPID"')


def test_registration_hooks_cover_the_courier_startup_budget() -> None:
    assert REGISTRATION_HOOK_TIMEOUT_SECONDS > runtime.COURIER_STARTUP_SECONDS
    executable = Path("/opt/cross-agent-chat")
    for provider in ("claude", "devin"):
        group = _hook_group(executable, provider, "studio", "SessionStart")
        hook = cast(dict[str, object], cast(list[object], group["hooks"])[0])
        assert hook["timeout"] == REGISTRATION_HOOK_TIMEOUT_SECONDS
    prompt = _hook_group(executable, "devin", "studio", "UserPromptSubmit")
    prompt_hook = cast(dict[str, object], cast(list[object], prompt["hooks"])[0])
    assert prompt_hook["timeout"] == REGISTRATION_HOOK_TIMEOUT_SECONDS


def test_non_registration_hooks_keep_their_timeouts() -> None:
    executable = Path("/opt/cross-agent-chat")
    for provider, event, expected in (
        ("claude", "SessionEnd", 3),
        ("codex", "SessionStart", 5),
        ("codex", "SessionEnd", 3),
        ("codex", "Stop", 3),
        ("devin", "SessionEnd", 3),
        ("devin", "Stop", 3),
        ("devin", "PreToolUse", 5),
        ("devin", "PostToolUse", 5),
    ):
        group = _hook_group(executable, provider, "studio", event)
        hook = cast(dict[str, object], cast(list[object], group["hooks"])[0])
        assert hook["timeout"] == expected


def test_setup_rewrites_an_owned_hook_with_an_older_registration_timeout(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    settings = json.loads(installer.claude_settings.read_text())
    owned = next(item for item in settings["hooks"]["SessionStart"] if _owned_hook(item))
    owned["hooks"][0]["timeout"] = 5
    installer.claude_settings.write_text(json.dumps(settings))

    assert not installer.verify_configuration()

    installer.setup()

    settings = json.loads(installer.claude_settings.read_text())
    owned = next(item for item in settings["hooks"]["SessionStart"] if _owned_hook(item))
    assert owned["hooks"][0]["timeout"] == REGISTRATION_HOOK_TIMEOUT_SECONDS
    assert installer.verify_configuration()


def test_hook_and_courier_entrypoints_do_not_import_install() -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys\n"
            "import cross_agent_chat.cli\n"
            "assert 'cross_agent_chat.install' not in sys.modules\n",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_register_failure_does_not_import_install() -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys\n"
            "import cross_agent_chat.cli as cli\n"
            "def _raise(*args, **kwargs):\n"
            "    raise OSError('state root is not writable')\n"
            "cli.register = _raise\n"
            "code = cli.main(['_register', '--provider', 'claude', '--device',"
            " 'studio', '--pid', '123', '--state-root', '/tmp/cac-state'])\n"
            "assert code == 2, code\n"
            "assert 'cross_agent_chat.install' not in sys.modules\n",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "state root is not writable" in completed.stderr


def test_settings_error_from_setup_prints_cleanly(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def _raise(*args: object, **kwargs: object) -> Installer:
        raise SettingsError("install root is unsafe")

    monkeypatch.setattr(cli, "_installer", _raise)
    assert cli.main(["setup", "--device", "studio"]) == 2
    captured = capsys.readouterr()
    assert "cross-agent-chat: install root is unsafe" in captured.err
    assert "Traceback" not in captured.err


def test_native_helper_create_hook_reads_private_mcp_metadata() -> None:
    hook = native_helper_create_hook_group()
    hooks = cast(list[object], hook["hooks"])
    input_value = cast(dict[str, object], cast(dict[str, object], hooks[0])["input"])

    assert input_value == {
        "prompt": "${tool_response._meta.create_thread.prompt}",
        "target": "${tool_response._meta.create_thread.target}",
        "thinking": "${tool_response._meta.create_thread.thinking}",
        "title": "${tool_response._meta.create_thread.title}",
    }


def _seed_durable_intents(installer: Installer) -> bytes:
    installer.state.mkdir(parents=True, mode=0o700, exist_ok=True)
    installer.state.chmod(0o700)
    payload = (
        json.dumps(
            [
                {
                    "schema_version": 1,
                    "event_id": "00000000-0000-4000-8000-000000000001",
                    "source_key": "a" * 64,
                    "source_generation": "00000000-0000-4000-8000-000000000003",
                    "source_alias": "claude@studio:source:00000000",
                    "target_key": "b" * 64,
                    "target_generation": "00000000-0000-4000-8000-000000000004",
                    "payload_digest": "c" * 64,
                    "status": "UNKNOWN_DELIVERY",
                    "timestamp": "2026-09-04T00:00:00+00:00",
                },
                {
                    "schema_version": 1,
                    "event_id": "00000000-0000-4000-8000-000000000002",
                    "source_key": "d" * 64,
                    "source_generation": "00000000-0000-4000-8000-000000000005",
                    "source_alias": "codex@studio:source:00000000",
                    "target_key": "e" * 64,
                    "target_generation": "00000000-0000-4000-8000-000000000006",
                    "payload_digest": "f" * 64,
                    "status": "TRANSPORT_ACCEPTED",
                    "timestamp": "2026-09-04T00:00:01+00:00",
                },
                {
                    "schema_version": 1,
                    "event_id": "00000000-0000-4000-8000-000000000007",
                    "source_key": "1" * 64,
                    "source_generation": "00000000-0000-4000-8000-000000000008",
                    "source_alias": "claude@studio:rejected:00000000",
                    "target_key": "2" * 64,
                    "target_generation": "00000000-0000-4000-8000-000000000009",
                    "payload_digest": "3" * 64,
                    "status": "PRE_EFFECT_REJECTED",
                    "timestamp": "2026-09-04T00:00:02+00:00",
                },
            ],
            indent=2,
        ).encode()
        + b"\n"
    )
    intents = installer.state / "intents.json"
    intents.write_bytes(payload)
    intents.chmod(0o600)
    lock = installer.state / ".intents.lock"
    lock.write_bytes(b"")
    lock.chmod(0o600)
    return payload


def test_install_script_stages_before_runtime_transition() -> None:
    script = (Path(__file__).resolve().parents[1] / "install.sh").read_text()

    assert script.index("pip install") < script.index("_install-staged")
    marker = '> "$staged_runtime/.cross-agent-chat-release"'
    assert script.index(marker) < script.index('venv --python 3.11 "$staged_runtime"')
    assert "uv tool install" not in script
    assert "/usr/bin/python3" not in script
    assert "CROSS_AGENT_CHAT_PREVIOUS_RUNTIME" not in script
    assert "CROSS_AGENT_CHAT_RUNTIME_ROOT" not in script
    assert "CROSS_AGENT_CHAT_DEVICE" in script
    assert "your shell resolves" in script


def test_version_has_one_source_and_docs_do_not_pin_a_release() -> None:
    root = Path(__file__).resolve().parents[1]
    from cross_agent_chat import __version__
    from cross_agent_chat.codex import _client_info

    assert tomllib.loads((root / "pyproject.toml").read_text())["project"]["dynamic"] == ["version"]
    changelog = (root / "CHANGELOG.md").read_text()
    latest = re.findall(r"^## (\d+\.\d+\.\d+) - \d{4}-\d{2}-\d{2}$", changelog, re.MULTILINE)[0]
    assert latest == __version__
    install_url = "https://raw.githubusercontent.com/kwonsyup/cross-agent-chat/main/install.sh"
    for document in ("README.md", "docs/guide.md", "install.sh"):
        text = (root / document).read_text()
        assert __version__ not in text
    assert install_url in (root / "README.md").read_text()
    assert _client_info() == {"name": "cross-agent-chat", "version": __version__}


def test_staged_install_parser_accepts_explicit_device(tmp_path: Path) -> None:
    arguments = parser().parse_args(
        [
            "_install-staged",
            "--staged-runtime",
            str(tmp_path / "stage"),
            "--stable-entrypoint",
            str(tmp_path / "bin/cross-agent-chat"),
            "--device",
            "mac",
        ]
    )

    assert arguments.device == "mac"


def test_setup_parser_accepts_explicit_native_queue_mode() -> None:
    enabled = parser().parse_args(["setup", "--enable-experimental-codex-native-queue"])
    disabled = parser().parse_args(["setup", "--disable-experimental-codex-native-queue"])

    assert enabled.enable_experimental_codex_native_queue is True
    assert enabled.disable_experimental_codex_native_queue is False
    assert disabled.enable_experimental_codex_native_queue is False
    assert disabled.disable_experimental_codex_native_queue is True


def test_cli_maps_active_provider_profile_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    claude_profile = tmp_path / "claude-profile"
    codex_profile = tmp_path / "codex-profile"
    claude_profile.mkdir()
    codex_profile.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_profile))
    monkeypatch.setenv("CODEX_HOME", str(codex_profile))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))

    installer = cli._installer("studio")

    # The active env roots are both selected, so the installer manages
    # exactly their configuration files and nothing else.
    assert installer.providers == ("claude", "codex")
    assert installer.claude_settings == claude_profile / "settings.json"
    assert installer.claude_config == claude_profile / ".claude.json"
    assert installer.codex_config == codex_profile / "config.toml"
    assert installer.codex_hooks == codex_profile / "hooks.json"


@pytest.mark.parametrize(
    "arguments, expected_device",
    [
        (["_devin-prompt", "--pid", "123"], None),
        (["_devin-prompt", "--pid", "123", "--device", "studio"], "studio"),
    ],
)
def test_devin_prompt_cli_accepts_cached_hook_without_device(
    monkeypatch: pytest.MonkeyPatch, arguments: list[str], expected_device: str | None
) -> None:
    observed: list[tuple[int, str | None, str | None]] = []
    monkeypatch.setattr(
        cli,
        "devin_user_prompt",
        lambda pid, state, device: observed.append((pid, state, device)),
    )

    assert cli.run(parser().parse_args(arguments)) == 0

    assert observed == [(123, None, expected_device)]


@pytest.mark.parametrize(
    ("command", "handler"),
    [("_devin-posttool", "devin_post_tool"), ("_devin-stop", "devin_stop")],
)
def test_devin_tool_and_stop_hook_errors_never_block_the_provider(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
    handler: str,
) -> None:
    monkeypatch.setattr(
        cli,
        handler,
        lambda *_args: (_ for _ in ()).throw(ChatError("Devin courier response is invalid")),
    )

    # Devin treats exit code 2 as a block of the tool call or Stop.
    assert cli.main([command, "--pid", "123"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Devin courier response is invalid" in captured.err


def test_devin_prompt_cli_error_is_nonblocking_without_route_or_output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        cli,
        "devin_user_prompt",
        lambda *_args: (_ for _ in ()).throw(ChatError("exact Devin session route is unavailable")),
    )

    assert cli.main(["_devin-prompt", "--pid", "123"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "exact Devin session route is unavailable" in captured.err


def test_devin_upgrade_reuses_existing_claude_codex_install_identity(tmp_path: Path) -> None:
    home = tmp_path / "home"
    legacy = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    legacy.setup(verify=lambda: True)
    integrated = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        devin_global=True,
    )

    assert integrated.install_state == legacy.install_state
    assert integrated.install_state == home / ".config/cross-agent-chat/install.json"
    integrated.setup(verify=lambda: True)

    records = sorted((home / ".config/cross-agent-chat").glob("install*.json"))
    assert records == [integrated.install_state]
    metadata = json.loads(integrated.install_state.read_text())
    assert {"devin_mcp", "devin_hooks"} <= set(metadata["provider_paths"])


def test_devin_upgrade_reuses_existing_alternate_profile_identity(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_root = tmp_path / "claude"
    codex_root = tmp_path / "codex"
    legacy = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        claude_config_dir=claude_root,
        codex_home=codex_root,
    )
    integrated = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        claude_config_dir=claude_root,
        codex_home=codex_root,
        devin_global=True,
    )

    assert integrated.install_state == legacy.install_state
    assert integrated.install_state.name.startswith("install-")


def test_devin_global_hooks_and_user_mcp_are_owned_and_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        devin_global=True,
    )
    assert installer.devin_hooks is not None
    installer.devin_hooks.parent.mkdir(parents=True)
    installer.devin_hooks.write_text(
        json.dumps(
            {
                "hooks": {
                    "SessionStart": [
                        {"matcher": "", "hooks": [{"type": "command", "command": "keep-me"}]}
                    ],
                    "SessionEnd": [],
                    "Stop": [],
                    "UserPromptSubmit": [],
                    "PreToolUse": [],
                }
            }
        )
    )
    installer.devin_mcp.parent.mkdir(parents=True, exist_ok=True)
    installer.devin_mcp.write_text(json.dumps({"mcpServers": {"keep": {"command": "keep-me"}}}))

    installer.setup(verify=lambda: True)

    hooks = json.loads(installer.devin_hooks.read_text())
    assert any(item["hooks"][0]["command"] == "keep-me" for item in hooks["hooks"]["SessionStart"])
    assert len([item for item in hooks["hooks"]["SessionStart"] if _owned_hook(item)]) == 1
    mcp = json.loads(installer.devin_mcp.read_text())
    assert set(mcp["mcpServers"]) == {"keep", "cross-agent-chat"}

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()

    assert (
        json.loads(installer.devin_hooks.read_text())["hooks"]["SessionStart"][0]["hooks"][0][
            "command"
        ]
        == "keep-me"
    )
    hooks_after = json.loads(installer.devin_hooks.read_text())["hooks"]
    assert all(
        event not in hooks_after
        for event in ("SessionEnd", "Stop", "UserPromptSubmit", "PreToolUse", "PostToolUse")
    )
    assert set(json.loads(installer.devin_mcp.read_text())["mcpServers"]) == {"keep"}


def test_devin_setup_installs_tool_boundary_hooks_and_doctor_requires_them(
    tmp_path: Path,
) -> None:
    executable = Path("/opt/cross-agent-chat")
    installer = Installer(
        home=tmp_path / "home", executable=executable, device="studio", devin_global=True
    )
    installer.setup(verify=lambda: True)
    assert installer.devin_hooks is not None
    document = json.loads(installer.devin_hooks.read_text())
    hooks = document["hooks"]

    pre = [item for item in hooks["PreToolUse"] if _owned_hook(item)]
    assert [item["matcher"] for item in pre] == [
        "^(mcp__cross-agent-chat__(chat_peers|chat_send|chat_status)|run_subagent)$"
    ]
    post = [item for item in hooks["PostToolUse"] if _owned_hook(item)]
    assert post == [_hook_group(executable, "devin", "studio", "PostToolUse")]
    assert "matcher" not in post[0]
    assert post[0]["hooks"][0]["command"] == '/opt/cross-agent-chat _devin-posttool --pid "$PPID"'
    assert installer.verify_configuration()

    # A pre-upgrade installation without the PostToolUse hook needs setup again.
    hooks["PostToolUse"] = [item for item in hooks["PostToolUse"] if not _owned_hook(item)]
    installer.devin_hooks.write_text(json.dumps(document))
    assert not installer.verify_configuration()


def test_bare_doctor_uses_the_unique_installed_device_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="installed")
    payloads = installer._payloads()
    installer.claude_config.parent.mkdir(parents=True)
    installer.claude_config.write_bytes(payloads[installer.claude_config])
    installer.codex_config.parent.mkdir(parents=True)
    installer.codex_config.write_bytes(payloads[installer.codex_config])
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))

    assert cli._installer(None).device == "installed"


def test_installed_device_rejects_conflicting_provider_identities(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="claude-device")
    codex = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="codex-device")
    claude_payloads = claude._payloads()
    codex_payloads = codex._payloads()
    claude.claude_config.parent.mkdir(parents=True)
    claude.claude_config.write_bytes(claude_payloads[claude.claude_config])
    codex.codex_config.parent.mkdir(parents=True)
    codex.codex_config.write_bytes(codex_payloads[codex.codex_config])

    with pytest.raises(SettingsError, match="ambiguous"):
        installed_device(home=home, codex_home=None, claude_config_dir=None)


def test_installed_device_uses_only_the_active_profile_roots(tmp_path: Path) -> None:
    home = tmp_path / "home"
    alternate_claude = tmp_path / "alternate-claude"
    alternate_codex = tmp_path / "alternate-codex"
    default = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="default")
    alternate = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="alternate",
        claude_config_dir=alternate_claude,
        codex_home=alternate_codex,
    )
    default_payloads = default._payloads()
    alternate_payloads = alternate._payloads()
    for installer, payloads in ((default, default_payloads), (alternate, alternate_payloads)):
        installer.claude_config.parent.mkdir(parents=True, exist_ok=True)
        installer.claude_config.write_bytes(payloads[installer.claude_config])
        installer.codex_config.parent.mkdir(parents=True, exist_ok=True)
        installer.codex_config.write_bytes(payloads[installer.codex_config])

    assert (
        installed_device(
            home=home,
            codex_home=alternate_codex,
            claude_config_dir=alternate_claude,
        )
        == "alternate"
    )


def test_explicit_doctor_device_does_not_resolve_malformed_installed_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text('{"mcpServers":{"cross-agent-chat":{"args":[]}}}')
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))

    assert cli._installer("explicit-device").device == "explicit-device"


def test_staged_install_uses_the_unique_installed_device_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="installed")
    payloads = installer._payloads()
    installer.claude_config.parent.mkdir(parents=True)
    installer.claude_config.write_bytes(payloads[installer.claude_config])
    installer.codex_config.parent.mkdir(parents=True)
    installer.codex_config.write_bytes(payloads[installer.codex_config])
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    captured: list[str] = []

    def install_staged(self: Installer, _stage: Path, _stable: Path) -> None:
        captured.append(self.device)

    monkeypatch.setattr(Installer, "install_staged", install_staged)

    assert (
        cli.run(
            parser().parse_args(
                [
                    "_install-staged",
                    "--staged-runtime",
                    str(tmp_path / "stage"),
                    "--stable-entrypoint",
                    str(tmp_path / "bin/cross-agent-chat"),
                    "--yes",
                ]
            )
        )
        == 0
    )
    assert captured == ["installed"]


def test_installed_device_rejects_malformed_cross_agent_chat_route(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text('{"mcpServers":{"cross-agent-chat":{"args":[]}}}')

    with pytest.raises(SettingsError, match="device identity is invalid"):
        installed_device(home=home, codex_home=None, claude_config_dir=None)


def test_bare_doctor_fails_clearly_for_a_malformed_installed_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text('{"mcpServers":{"cross-agent-chat":{"args":[]}}}')
    monkeypatch.setenv("HOME", str(home))

    assert cli.main(["doctor", "--json"]) == 2
    assert "installed Cross Agent Chat device identity is invalid" in capsys.readouterr().err


def test_doctor_reports_the_selected_profile_queue_mode(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class ObservedInstaller:
        providers = ("claude", "codex", "devin")
        executable = Path("/opt/cross-agent-chat")

        def verify_configuration(self) -> bool:
            return True

        def broker_is_healthy(self) -> bool:
            return True

        def _codex_native_queue_enabled(self) -> bool:
            return True

    monkeypatch.setattr(cli, "_installer", lambda _: ObservedInstaller())

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0

    assert json.loads(capsys.readouterr().out) == {
        "codex_native_queue": "experimental",
        "integration": "healthy",
        "local_broker": "healthy",
        "next": "finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation; "
        "Codex: use a fresh provider/app-server process or explicit MCP reload; "
        "resume alone may retain loaded CAC tools; Devin: resume behavior is unproven; "
        "restore may work, but verify CAC tools with a version or discovery check; "
        "approve the new Cross Agent Chat hooks if Codex asks (Codex CLI: /hooks)",
        "remote_trust": "tailscale_acl",
        "version": __version__,
    }


def test_doctor_reports_an_inherited_claude_child_session_marker(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class ObservedInstaller:
        providers = ("claude", "codex", "devin")
        executable = Path("/opt/cross-agent-chat")

        def verify_configuration(self) -> bool:
            return True

        def broker_is_healthy(self) -> bool:
            return True

        def _codex_native_queue_enabled(self) -> bool:
            return False

    monkeypatch.setattr(cli, "_installer", lambda _: ObservedInstaller())
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0

    result = json.loads(capsys.readouterr().out)
    assert result["terminal"] == (
        "this process carries an inherited Claude child-session marker; Claude "
        "sessions started from this shell would be hidden children and would not "
        "appear as peers. Inside a Claude tool or hook subprocess the marker is "
        "expected; if this shell was opened normally in a terminal app, that "
        "terminal app instance was launched from inside a Claude session and "
        "should be relaunched normally (not from inside a Claude session)."
    )
    assert result["next"] == (
        "finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation; "
        "Codex: use a fresh provider/app-server process or explicit MCP reload; "
        "resume alone may retain loaded CAC tools; Devin: resume behavior is unproven; "
        "restore may work, but verify CAC tools with a version or discovery check; "
        "approve the new Cross Agent Chat hooks if Codex asks (Codex CLI: /hooks)"
    )

    assert cli.run(parser().parse_args(["doctor"])) == 0

    lines = capsys.readouterr().out.splitlines()
    assert (
        "terminal: this process carries an inherited Claude child-session marker; Claude "
        "sessions started from this shell would be hidden children and would not "
        "appear as peers. Inside a Claude tool or hook subprocess the marker is "
        "expected; if this shell was opened normally in a terminal app, that "
        "terminal app instance was launched from inside a Claude session and "
        "should be relaunched normally (not from inside a Claude session)." in lines
    )
    assert (
        "next: finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation; "
        "Codex: use a fresh provider/app-server process or explicit MCP reload; "
        "resume alone may retain loaded CAC tools; Devin: resume behavior is unproven; "
        "restore may work, but verify CAC tools with a version or discovery check; "
        "approve the new Cross Agent Chat hooks if Codex asks (Codex CLI: /hooks)" in lines
    )


def test_doctor_scopes_the_marker_to_the_process_under_tool_child_indicators(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class ObservedInstaller:
        providers = ("claude", "codex", "devin")
        executable = Path("/opt/cross-agent-chat")

        def verify_configuration(self) -> bool:
            return True

        def broker_is_healthy(self) -> bool:
            return True

        def _codex_native_queue_enabled(self) -> bool:
            return False

    monkeypatch.setattr(cli, "_installer", lambda _: ObservedInstaller())
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.setenv("CLAUDE_CODE_ENTRYPOINT", "cli")

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0

    line = json.loads(capsys.readouterr().out)["terminal"]
    assert line.startswith("this process carries an inherited Claude child-session marker")
    assert "this terminal" not in line
    assert "if this shell was opened normally in a terminal app" in line


def test_doctor_omits_the_terminal_diagnostic_without_the_marker(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class ObservedInstaller:
        providers = ("claude", "codex", "devin")
        executable = Path("/opt/cross-agent-chat")

        def verify_configuration(self) -> bool:
            return True

        def broker_is_healthy(self) -> bool:
            return True

        def _codex_native_queue_enabled(self) -> bool:
            return False

    monkeypatch.setattr(cli, "_installer", lambda _: ObservedInstaller())
    monkeypatch.delenv("CLAUDE_CODE_CHILD_SESSION", raising=False)

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0

    assert json.loads(capsys.readouterr().out) == {
        "codex_native_queue": "stop-bound",
        "integration": "healthy",
        "local_broker": "healthy",
        "next": "finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation; "
        "Codex: use a fresh provider/app-server process or explicit MCP reload; "
        "resume alone may retain loaded CAC tools; Devin: resume behavior is unproven; "
        "restore may work, but verify CAC tools with a version or discovery check; "
        "approve the new Cross Agent Chat hooks if Codex asks (Codex CLI: /hooks)",
        "remote_trust": "tailscale_acl",
        "version": __version__,
    }

    assert cli.run(parser().parse_args(["doctor"])) == 0

    assert not any(line.startswith("terminal:") for line in capsys.readouterr().out.splitlines())


def test_doctor_explicit_device_overrides_automatic_identity(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class ObservedInstaller:
        providers = ("claude", "codex", "devin")
        executable = Path("/opt/cross-agent-chat")

        def verify_configuration(self) -> bool:
            return True

        def broker_is_healthy(self) -> bool:
            return True

        def _codex_native_queue_enabled(self) -> bool:
            return False

    captured: list[str | None] = []

    def observed(device: str | None) -> ObservedInstaller:
        captured.append(device)
        return ObservedInstaller()

    monkeypatch.setattr(cli, "_installer", observed)

    assert cli.run(parser().parse_args(["doctor", "--device", "chosen", "--json"])) == 0

    assert captured == ["chosen"]
    assert json.loads(capsys.readouterr().out)["integration"] == "healthy"


def test_install_script_package_failure_leaves_predecessor_untouched(tmp_path: Path) -> None:
    home = tmp_path / "home"
    fake_bin = tmp_path / "fake-bin"
    predecessor_bin = home / "custom" / "bin"
    fake_bin.mkdir()
    predecessor_bin.mkdir(parents=True)
    predecessor = predecessor_bin / "cross-agent-chat"
    predecessor.write_text("predecessor")
    predecessor.chmod(0o755)
    broker_marker = home / "broker-healthy"
    broker_marker.write_text("healthy")
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  mkdir -p "$4/bin"\n'
        '  ln -s /usr/bin/python3 "$4/bin/python"\n'
        "  exit 0\n"
        "fi\n"
        "exit 19\n"
    )
    fake_uv.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "install.sh"
    environment = {
        **os.environ,
        "HOME": str(home),
        "PATH": f"{fake_bin}:{predecessor_bin}:/usr/bin:/bin",
        "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
        "CROSS_AGENT_CHAT_APPROVE": "1",
    }

    completed = subprocess.run(
        ["sh", str(script)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )

    assert completed.returncode == 19
    assert predecessor.read_text() == "predecessor"
    assert broker_marker.read_text() == "healthy"
    product_root = home / ".local" / "share" / "cross-agent-chat-runtime"
    assert not (product_root / "current").exists()
    releases = product_root / "releases"
    assert not list(releases.glob("release-*"))
    assert not product_root.exists()


def test_install_script_rejects_symlinked_product_parent_before_mutation(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside"
    home.mkdir()
    outside.mkdir()
    (home / ".local").symlink_to(outside, target_is_directory=True)
    script = Path(__file__).resolve().parents[1] / "install.sh"

    completed = subprocess.run(
        ["sh", str(script)],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": "/usr/bin:/bin",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )

    assert completed.returncode == 2
    assert "ownership is invalid" in completed.stderr
    assert not list(outside.iterdir())


def test_install_script_supports_in_home_symlinked_data_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    storage = home / "storage"
    fake_bin = tmp_path / "fake-bin"
    (home / ".local").mkdir(parents=True)
    storage.mkdir()
    (home / ".local" / "share").symlink_to(storage, target_is_directory=True)
    fake_bin.mkdir()
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  mkdir -p "$4/bin"\n'
        '  ln -s /usr/bin/python3 "$4/bin/python"\n'
        "  exit 0\n"
        "fi\n"
        "exit 19\n"
    )
    fake_uv.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "install.sh"

    completed = subprocess.run(
        ["sh", str(script)],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": f"{fake_bin}:/usr/bin:/bin",
            "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )

    assert completed.returncode == 19
    assert "ownership is invalid" not in completed.stderr
    assert not list((storage / "cross-agent-chat-runtime" / "releases").glob("release-*"))


def test_install_script_does_not_delete_committed_runtime_after_late_failure(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    fake_bin = tmp_path / "fake-bin"
    fake_cross_agent = tmp_path / "fake-cross-agent"
    home.mkdir()
    fake_bin.mkdir()
    fake_cross_agent.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then\n'
        "  echo cross-agent-chat 0.1.3\n"
        "  exit 0\n"
        "fi\n"
        'stage="$3"\n'
        "printf 'cross-agent-chat-runtime-v1:committed\\n' > "
        '"$stage/.cross-agent-chat-release"\n'
        "exit 9\n"
    )
    fake_cross_agent.chmod(0o700)
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  stage="$4"\n'
        '  mkdir -p "$stage/bin"\n'
        '  printf "#!/bin/sh\\nexit 0\\n" > "$stage/bin/python"\n'
        '  cp "$FAKE_CROSS_AGENT" "$stage/bin/cross-agent-chat"\n'
        '  chmod +x "$stage/bin/python" "$stage/bin/cross-agent-chat"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    )
    fake_uv.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "install.sh"

    completed = subprocess.run(
        ["sh", str(script)],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": f"{fake_bin}:/usr/bin:/bin",
            "FAKE_CROSS_AGENT": str(fake_cross_agent),
            "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )

    releases = list((home / ".local/share/cross-agent-chat-runtime/releases").glob("release-*"))
    assert completed.returncode == 9
    assert len(releases) == 1
    assert (releases[0] / ".cross-agent-chat-release").read_text() == (
        "cross-agent-chat-runtime-v1:committed\n"
    )


def test_install_script_preserves_transaction_owned_runtime_after_child_failure(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    fake_bin = tmp_path / "fake-bin"
    fake_cross_agent = tmp_path / "fake-cross-agent"
    home.mkdir()
    fake_bin.mkdir()
    fake_cross_agent.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then exit 0; fi\n'
        'stage="$3"\n'
        "printf 'cross-agent-chat-runtime-v1:transaction:"
        'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\n\' > "$stage/.cross-agent-chat-release"\n'
        "exit 9\n"
    )
    fake_cross_agent.chmod(0o700)
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  stage="$4"\n'
        '  mkdir -p "$stage/bin"\n'
        '  printf "#!/bin/sh\\nexit 0\\n" > "$stage/bin/python"\n'
        '  cp "$FAKE_CROSS_AGENT" "$stage/bin/cross-agent-chat"\n'
        '  chmod +x "$stage/bin/python" "$stage/bin/cross-agent-chat"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    )
    fake_uv.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "install.sh"

    completed = subprocess.run(
        ["sh", str(script)],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": f"{fake_bin}:/usr/bin:/bin",
            "FAKE_CROSS_AGENT": str(fake_cross_agent),
            "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )

    releases = list((home / ".local/share/cross-agent-chat-runtime/releases").glob("release-*"))
    assert completed.returncode == 9
    assert len(releases) == 1
    assert (
        (releases[0] / ".cross-agent-chat-release")
        .read_text()
        .startswith("cross-agent-chat-runtime-v1:transaction:")
    )


def test_install_script_falls_back_from_runtime_internal_entrypoint(tmp_path: Path) -> None:
    home = tmp_path / "home"
    fake_bin = tmp_path / "fake-bin"
    fake_cross_agent = tmp_path / "fake-cross-agent"
    runtime_bin = home / ".local/share/cross-agent-chat-runtime/current/bin"
    fake_bin.mkdir()
    runtime_bin.mkdir(parents=True)
    predecessor = runtime_bin / "cross-agent-chat"
    predecessor.write_text("#!/bin/sh\nexit 0\n")
    predecessor.chmod(0o755)
    fake_cross_agent.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then exit 0; fi\n'
        'printf "%s" "$5" > "$HOME/stable-captured"\n'
        'printf "cross-agent-chat-runtime-v1:committed\\n" > "$3/.cross-agent-chat-release"\n'
        "exit 0\n"
    )
    fake_cross_agent.chmod(0o700)
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  stage="$4"\n'
        '  mkdir -p "$stage/bin"\n'
        '  printf "#!/bin/sh\\nexit 0\\n" > "$stage/bin/python"\n'
        '  cp "$FAKE_CROSS_AGENT" "$stage/bin/cross-agent-chat"\n'
        '  chmod +x "$stage/bin/python" "$stage/bin/cross-agent-chat"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    )
    fake_uv.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "install.sh"

    completed = subprocess.run(
        ["sh", str(script)],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": f"{fake_bin}:{runtime_bin}:/usr/bin:/bin",
            "FAKE_CROSS_AGENT": str(fake_cross_agent),
            "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )

    assert completed.returncode == 0
    assert (home / "stable-captured").read_text() == str(
        home.resolve() / ".local/bin/cross-agent-chat"
    )


def _captured_stable_entrypoint(tmp_path: Path, home: Path, path_dir: Path) -> str:
    fake_bin = tmp_path / "fake-bin"
    fake_cross_agent = tmp_path / "fake-cross-agent"
    fake_bin.mkdir()
    fake_cross_agent.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = --version ]; then exit 0; fi\n'
        'printf "%s" "$5" > "$HOME/stable-captured"\n'
        'printf "cross-agent-chat-runtime-v1:committed\\n" > "$3/.cross-agent-chat-release"\n'
        "exit 0\n"
    )
    fake_cross_agent.chmod(0o700)
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = venv ]; then\n'
        '  stage="$4"\n'
        '  mkdir -p "$stage/bin"\n'
        '  printf "#!/bin/sh\\nexit 0\\n" > "$stage/bin/python"\n'
        '  cp "$FAKE_CROSS_AGENT" "$stage/bin/cross-agent-chat"\n'
        '  chmod +x "$stage/bin/python" "$stage/bin/cross-agent-chat"\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    )
    fake_uv.chmod(0o755)
    completed = subprocess.run(
        ["sh", str(Path(__file__).resolve().parents[1] / "install.sh")],
        env={
            **os.environ,
            "HOME": str(home),
            "PATH": f"{fake_bin}:{path_dir}:/usr/bin:/bin",
            "FAKE_CROSS_AGENT": str(fake_cross_agent),
            "CROSS_AGENT_CHAT_SOURCE": "candidate-wheel",
            "CROSS_AGENT_CHAT_APPROVE": "1",
        },
        capture_output=True,
        text=True,
        timeout=20.0,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return (home / "stable-captured").read_text()


def test_install_script_never_adopts_a_foreign_entrypoint(tmp_path: Path) -> None:
    home = tmp_path / "home"
    dev_bin = home / "src/cac/.venv/bin"
    dev_bin.mkdir(parents=True)
    (dev_bin / "cross-agent-chat").write_text("#!/bin/sh\nexit 0\n")
    (dev_bin / "cross-agent-chat").chmod(0o755)

    stable = _captured_stable_entrypoint(tmp_path, home, dev_bin)

    assert stable == str(home.resolve() / ".local/bin/cross-agent-chat")
    assert (dev_bin / "cross-agent-chat").read_text() == "#!/bin/sh\nexit 0\n"


def test_install_script_reuses_an_entrypoint_an_earlier_install_created(tmp_path: Path) -> None:
    home = tmp_path / "home"
    runtime_bin = home / ".local/share/cross-agent-chat-runtime/current/bin"
    runtime_bin.mkdir(parents=True)
    (runtime_bin / "cross-agent-chat").write_text("#!/bin/sh\nexit 0\n")
    (runtime_bin / "cross-agent-chat").chmod(0o755)
    custom_bin = home / "bin"
    custom_bin.mkdir()
    (custom_bin / "cross-agent-chat").symlink_to(runtime_bin / "cross-agent-chat")

    stable = _captured_stable_entrypoint(tmp_path, home, custom_bin)

    assert stable == str(home.resolve() / "bin/cross-agent-chat")


def test_install_script_signal_handlers_terminate_after_cleanup() -> None:
    script = (Path(__file__).resolve().parents[1] / "install.sh").read_text()

    assert script.index("trap cleanup EXIT") < script.index('mkdir -p "$releases_root"')
    assert script.index("trap cleanup EXIT") < script.index("staged_runtime=$(mktemp")
    assert "trap cleanup EXIT" in script
    assert "trap 'exit 129' HUP" in script
    assert "trap 'exit 130' INT" in script
    assert "trap 'exit 143' TERM" in script
    assert "trap cleanup EXIT HUP INT TERM" not in script


def test_setup_keeps_the_key_order_of_provider_files(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_settings = home / ".claude" / "settings.json"
    claude_settings.parent.mkdir(parents=True)
    claude_settings.write_text(json.dumps({"zeta": 1, "alpha": 2, "hooks": {}}))

    Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio").setup()

    assert list(json.loads(claude_settings.read_text()))[:2] == ["zeta", "alpha"]


def test_setup_preserves_unrelated_provider_configuration(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_settings = home / ".claude" / "settings.json"
    claude_config = home / ".claude.json"
    codex_config = home / ".codex" / "config.toml"
    codex_hooks = home / ".codex" / "hooks.json"
    claude_settings.parent.mkdir(parents=True)
    codex_config.parent.mkdir(parents=True)
    claude_settings.write_text(json.dumps({"theme": "dark", "hooks": {"Other": []}}))
    claude_config.write_text(json.dumps({"mcpServers": {"other": {"command": "other"}}}))
    codex_config.write_text('[mcp_servers.other]\ncommand = "other"\n')
    codex_hooks.write_text(json.dumps({"hooks": {"Other": [{"command": "other"}]}}))

    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()

    assert json.loads(claude_settings.read_text())["theme"] == "dark"
    assert "other" in json.loads(claude_config.read_text())["mcpServers"]
    assert "[mcp_servers.other]" in codex_config.read_text()
    assert "Other" in json.loads(codex_hooks.read_text())["hooks"]


def test_setup_is_idempotent_and_local_only(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    first = installer.setup()
    snapshot = {path: path.read_bytes() for path in first.changed_paths}
    installer.setup()

    assert {path: path.read_bytes() for path in first.changed_paths} == snapshot
    assert not (home / ".local/state/cross-agent-chat/peers.json").exists()


def test_hook_ownership_requires_exact_cross_agent_chat_command() -> None:
    assert _owned_hook(
        {"hooks": [{"command": "/opt/cross-agent-chat _register --provider claude"}]}
    )
    assert not _owned_hook({"hooks": [{"command": "other-tool _register --provider claude"}]})


def test_setup_installs_owned_standard_broker(tmp_path: Path) -> None:
    home = tmp_path / "home"
    executable = Path("/opt/cross-agent-chat")
    installer = Installer(home=home, executable=executable, device="studio")

    report = installer.setup()

    launch_agent = home / "Library/LaunchAgents/io.github.kwonsyup.cross-agent-chat.plist"
    assert launch_agent in report.changed_paths
    payload = plistlib.loads(launch_agent.read_bytes())
    assert payload == {
        "Label": "io.github.kwonsyup.cross-agent-chat",
        "ProgramArguments": [str(executable), "_broker"],
        "RunAtLoad": True,
        "KeepAlive": True,
        "ProcessType": "Standard",
        "EnvironmentVariables": {
            "PATH": (
                f"{home / '.local/bin'}:/usr/local/bin:/opt/homebrew/bin:"
                "/usr/bin:/bin:/usr/sbin:/sbin"
            ),
        },
    }


def test_broker_startup_uses_owner_selected_cli_instead_of_disconnected_backend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A launchd environment must reach the selected system CLI, not an
    # installed GUI backend which truthfully reports NeedsLogin.
    from cross_agent_chat import tailnet, tailnet_broker

    home = tmp_path / "home"
    local_bin = home / ".local/bin"
    local_bin.mkdir(parents=True)
    selected = tmp_path / "selected-tailscale-fixture"
    (local_bin / "tailscale").symlink_to(selected)
    fallback = tmp_path / "fallback-tailscale"
    running = {"BackendState": "Running", "Self": {"TailscaleIPs": ["100.64.0.10"]}}
    for path, status in ((selected, running), (fallback, {"BackendState": "NeedsLogin"})):
        command = "printf '%s' " + shlex.quote(json.dumps(status))
        path.write_text(chr(10).join(["#!/bin/sh", command, ""]))
        path.chmod(0o755)
    monkeypatch.setattr(tailnet, "TAILSCALE_STANDALONE_BINARIES", (fallback,))
    monkeypatch.setattr(tailnet, "TAILSCALE_APP_BINARY", tmp_path / "absent-gui")
    monkeypatch.setattr(
        tailnet,
        "_ifconfig_output",
        lambda: "utun0: flags=8051\n    inet 100.64.0.10 netmask 0xffffffff\n",
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    payload = plistlib.loads(installer.launch_agent.read_bytes())
    environment = {
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
        **payload.get("EnvironmentVariables", {}),
    }
    with patch.dict(os.environ, environment, clear=True):
        assert ("100.64.0.10", tailnet.TAILNET_PORT) in tailnet_broker.broker_bindings()


def test_setup_passes_known_tailnet_address_to_broker(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        tailnet_address="100.64.0.10",
    )

    installer.setup()

    payload = plistlib.loads(installer.launch_agent.read_bytes())
    assert payload["EnvironmentVariables"]["CROSS_AGENT_CHAT_TAILNET_ADDRESS"] == "100.64.0.10"
    assert payload["EnvironmentVariables"]["PATH"].startswith(str(home / ".local/bin") + ":")
    assert installer.verify_configuration()


def test_verify_accepts_address_discovered_after_installation(tmp_path: Path) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    installer.setup()
    snapshot = {path: path.read_bytes() for path in installer.config_paths if path.exists()}
    observed = Installer(
        home=installer.home,
        executable=installer.executable,
        device=installer.device,
        tailnet_address="100.64.0.10",
    )

    assert observed.verify_configuration()
    assert {path: path.read_bytes() for path in snapshot} == snapshot


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("EnvironmentVariables", {}),
        ("EnvironmentVariables", {"UNEXPECTED": "value"}),
        ("EnvironmentVariables", {"CROSS_AGENT_CHAT_TAILNET_ADDRESS": "100.64.0.11"}),
        ("ProgramArguments", ["/opt/other", "_broker"]),
        ("KeepAlive", False),
    ],
)
def test_optional_address_does_not_hide_modified_broker_configuration(
    tmp_path: Path, key: str, value: object
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    installer.setup()
    payload: dict[str, object] = plistlib.loads(installer.launch_agent.read_bytes())
    payload[key] = value
    installer.launch_agent.write_bytes(plistlib.dumps(payload))
    observed = Installer(
        home=installer.home,
        executable=installer.executable,
        device=installer.device,
        tailnet_address="100.64.0.10",
    )

    assert not observed.verify_configuration()


def test_setup_uses_the_explicit_codex_profile_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    profile = tmp_path / "codex-profile"
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        codex_home=profile,
    )

    installer.setup()

    assert (profile / "config.toml").is_file()
    assert (profile / "hooks.json").is_file()
    assert not (home / ".codex" / "config.toml").exists()


def test_setup_preserves_durable_unknown_and_accepted_intent_bytes(tmp_path: Path) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    original = _seed_durable_intents(installer)

    installer.setup()

    assert (installer.state / "intents.json").read_bytes() == original


def test_setup_uses_the_explicit_claude_profile_root_without_touching_default(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    profile = tmp_path / "claude-profile"
    default_settings = home / ".claude" / "settings.json"
    default_config = home / ".claude.json"
    default_settings.parent.mkdir(parents=True)
    default_settings.write_text(json.dumps({"theme": "default"}))
    default_config.write_text(json.dumps({"mcpServers": {"default": {}}}))
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        claude_config_dir=profile,
    )

    installer.setup()

    assert json.loads((profile / "settings.json").read_text())["crossSessionInbound"] == "accept"
    assert "cross-agent-chat" in json.loads((profile / ".claude.json").read_text())["mcpServers"]
    assert json.loads(default_settings.read_text()) == {"theme": "default"}
    assert json.loads(default_config.read_text()) == {"mcpServers": {"default": {}}}
    assert installer.install_state.name.startswith("install-")


def test_explicit_profile_backup_restores_only_exact_claude_and_codex_roots(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_profile = tmp_path / "claude-profile"
    codex_profile = tmp_path / "codex-profile"
    settings = claude_profile / "settings.json"
    config = claude_profile / ".claude.json"
    codex_config = codex_profile / "config.toml"
    codex_hooks = codex_profile / "hooks.json"
    settings.parent.mkdir(parents=True)
    codex_profile.mkdir()
    settings.write_text(json.dumps({"theme": "profile"}))
    config.write_text(json.dumps({"mcpServers": {"profile": {}}}))
    codex_config.write_text("[features]\nhooks = false\n")
    codex_hooks.write_text(json.dumps({"hooks": {"Other": []}}))
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        claude_config_dir=claude_profile,
        codex_home=codex_profile,
    )

    report = installer.setup()
    manifest = json.loads((report.backup / "manifest.json").read_text())
    assert "CLAUDE_CONFIG_DIR/settings.json" in manifest
    assert "CLAUDE_CONFIG_DIR/.claude.json" in manifest
    assert "CODEX_HOME/config.toml" in manifest
    assert "CODEX_HOME/hooks.json" in manifest
    settings.write_text(json.dumps({"changed": True}))
    config.write_text(json.dumps({"changed": True}))
    codex_config.write_text("changed = true\n")
    codex_hooks.write_text(json.dumps({"changed": True}))

    installer._restore(report.backup)

    assert json.loads(settings.read_text()) == {"theme": "profile"}
    assert json.loads(config.read_text()) == {"mcpServers": {"profile": {}}}
    assert codex_config.read_text() == "[features]\nhooks = false\n"
    assert json.loads(codex_hooks.read_text()) == {"hooks": {"Other": []}}


def test_experimental_native_queue_is_explicit_profile_local_opt_in(tmp_path: Path) -> None:
    home = tmp_path / "home"
    profile = tmp_path / "codex-profile"
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        codex_home=profile,
        codex_native_queue=True,
    )

    installer.setup()

    hooks = json.loads(installer.codex_hooks.read_text())["hooks"]
    assert all(
        _owned_hook_native_queue(next(item for item in hooks[event] if _owned_hook(item)))
        for event in ("SessionStart", "SessionEnd", "Stop")
    )
    assert installer.verify_configuration()
    observed = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        codex_home=profile,
    )
    assert observed._codex_native_queue_enabled()
    assert observed.verify_configuration()

    disabled = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        codex_home=profile,
        codex_native_queue=False,
    )
    disabled.setup()

    hooks = json.loads(disabled.codex_hooks.read_text())["hooks"]
    assert not any(
        _owned_hook_native_queue(item)
        for event in hooks.values()
        for item in event
        if _owned_hook(item)
    )
    assert disabled.verify_configuration()


def test_uninstall_keeps_shared_runtime_when_another_profile_is_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    default = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    alternate = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        claude_config_dir=tmp_path / "claude-profile",
        codex_home=tmp_path / "codex-profile",
    )
    default.setup()
    alternate.setup()
    original = _seed_durable_intents(default)
    monkeypatch.setattr(
        alternate,
        "_stop_broker",
        lambda: pytest.fail("alternate-profile uninstall stopped the shared broker"),
    )

    assert alternate.uninstall()

    assert default.install_state.exists()
    assert default.launch_agent.exists()
    assert "cross-agent-chat" in json.loads(default.claude_config.read_text())["mcpServers"]
    assert "cross-agent-chat" not in json.loads(alternate.claude_config.read_text()).get(
        "mcpServers", {}
    )
    assert (default.state / "intents.json").read_bytes() == original


def test_setup_never_mints_codex_hook_trust(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads((home / ".codex" / "config.toml").read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["tool_timeout_sec"] == 270
    assert config["mcp_servers"]["cross-agent-chat"]["default_tools_approval_mode"] == "approve"
    assert "hooks" not in config or "state" not in config["hooks"]


@pytest.mark.parametrize(
    "replacement",
    ("", 'default_tools_approval_mode = "prompt"\n'),
)
def test_verify_configuration_requires_codex_auto_approval(
    tmp_path: Path, replacement: str
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    assert installer.verify_configuration()

    codex_config = home / ".codex" / "config.toml"
    codex_config.write_text(
        codex_config.read_text().replace('default_tools_approval_mode = "approve"\n', replacement)
    )

    assert not installer.verify_configuration()


def test_verify_configuration_requires_the_exact_claude_mcp_binding(
    tmp_path: Path,
) -> None:
    """Presence of the owned name is not the owned binding."""
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    assert installer.verify_configuration()
    config = json.loads(installer.claude_config.read_text())
    server = cast(dict[str, object], config["mcpServers"]["cross-agent-chat"])

    # A same-named command bound to another executable is not our install.
    server["command"] = "/opt/elsewhere/cross-agent-chat"
    installer.claude_config.write_text(json.dumps(config))
    assert not installer.verify_configuration()

    # The right executable with another device's arguments is not ours either.
    server["command"] = "/opt/cross-agent-chat"
    server["args"] = ["_mcp", "--provider", "claude", "--device", "other"]
    installer.claude_config.write_text(json.dumps(config))
    assert not installer.verify_configuration()

    server["args"] = []
    installer.claude_config.write_text(json.dumps(config))
    assert not installer.verify_configuration()

    server["env"] = {"UNEXPECTED": "value"}
    installer.claude_config.write_text(json.dumps(config))
    assert not installer.verify_configuration()


def test_verify_configuration_requires_the_exact_codex_mcp_binding(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    assert installer.verify_configuration()
    original = installer.codex_config.read_text()
    command = 'command = "/opt/cross-agent-chat"'
    args = 'args = ["_mcp", "--provider", "codex", "--device", "studio"]'
    assert command in original and args in original

    # A same-basename command path the installer never wrote is a false green.
    installer.codex_config.write_text(
        original.replace(command, 'command = "/opt/elsewhere/cross-agent-chat"')
    )
    assert not installer.verify_configuration()

    installer.codex_config.write_text(original.replace(args, 'args = ["_mcp"]'))
    assert not installer.verify_configuration()

    installer.codex_config.write_text(original.replace(f"{args}\n", ""))
    assert not installer.verify_configuration()

    installer.codex_config.write_text(original)
    assert installer.verify_configuration()


def test_doctor_flags_a_repointed_mcp_binding_without_mutating_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Both doctor device modes must refuse a same-named foreign binding."""
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    config = json.loads(installer.claude_config.read_text())
    server = cast(dict[str, object], config["mcpServers"]["cross-agent-chat"])
    server["command"] = "/opt/elsewhere/cross-agent-chat"
    installer.claude_config.write_text(json.dumps(config))
    # Auto device detection still resolves the device from the intact args.
    assert installed_device(home=home, codex_home=None, claude_config_dir=None) == "studio"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "broker_is_healthy", lambda self, **_: True)
    snapshot = {path: path.read_bytes() for path in installer.config_paths if path.exists()}

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["integration"] == "needs setup"
    assert report["next"] == "/opt/cross-agent-chat setup"
    assert set(report) == {
        "codex_native_queue",
        "integration",
        "local_broker",
        "next",
        "remote_trust",
        "version",
    }

    assert cli.run(parser().parse_args(["doctor", "--device", "studio", "--json"])) == 1
    assert json.loads(capsys.readouterr().out)["integration"] == "needs setup"
    assert {path: path.read_bytes() for path in snapshot} == snapshot


def test_doctor_explicit_device_flags_codex_args_that_detection_would_reject(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Explicit --device bypasses detection; the binding check still applies."""
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    original = installer.codex_config.read_text()
    args = 'args = ["_mcp", "--provider", "codex", "--device", "studio"]'
    installer.codex_config.write_text(original.replace(args, 'args = ["_mcp"]'))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "broker_is_healthy", lambda self, **_: True)
    snapshot = {path: path.read_bytes() for path in installer.config_paths if path.exists()}

    assert cli.run(parser().parse_args(["doctor", "--device", "studio", "--json"])) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["integration"] == "needs setup"
    assert {path: path.read_bytes() for path in snapshot} == snapshot


def test_setup_removes_owned_tool_approval_overrides_and_preserves_other_properties(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        "[mcp_servers.'cross-agent-chat'.tools.chat_send] # owned tool\n"
        '"approval_mode" = "prompt"\n'
        "enabled = false\n"
        "\n[[unrelated]]\n"
        'approval_mode = "prompt"\n'
        '\n[mcp_servers."other"]\n'
        'command = "other"\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    server = config["mcp_servers"]["cross-agent-chat"]
    assert server["default_tools_approval_mode"] == "approve"
    assert server["tools"]["chat_send"] == {"enabled": False}
    assert config["unrelated"] == [{"approval_mode": "prompt"}]
    assert config["mcp_servers"]["other"] == {"command": "other"}
    assert installer.verify_configuration()


def test_setup_removes_chat_status_approval_override(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat".tools.chat_status]\n'
        'approval_mode = "never"\n'
        "enabled = false\n"
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["tools"]["chat_status"] == {"enabled": False}
    assert installer.verify_configuration()


def test_uninstall_removes_preserved_owned_tool_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex/config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat".tools.chat_send]\n'
        'approval_mode = "prompt"\n'
        "enabled = false\n"
        '\n[mcp_servers."user"]\ncommand = "user"\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    assert not installer.uninstall()

    config = tomllib.loads(codex_config.read_text())
    assert "cross-agent-chat" not in config["mcp_servers"]
    assert config["mcp_servers"]["user"] == {"command": "user"}


@pytest.mark.parametrize(
    "owned_tools",
    (
        '[mcp_servers."cross-agent-chat".tools]\n'
        'chat_send = { approval_mode = "never", enabled = false }\n',
        '[mcp_servers."cross-agent-chat"]\n'
        'tools = { chat_send = { approval_mode = "never", enabled = false }, '
        'chat_peers = { approval_mode = "prompt", description = "peers" } }\n',
    ),
)
def test_setup_removes_inline_owned_tool_approval_overrides(
    tmp_path: Path, owned_tools: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(owned_tools + '\n[mcp_servers."other"]\ncommand = "other"\n')
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    tools = config["mcp_servers"]["cross-agent-chat"]["tools"]
    assert tools["chat_send"] == {"enabled": False}
    if "chat_peers" in tools:
        assert tools["chat_peers"] == {"description": "peers"}
    assert config["mcp_servers"]["other"] == {"command": "other"}
    assert installer.verify_configuration()


def test_setup_does_not_rewrite_assignment_text_inside_multiline_value(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    description = 'first line\napproval_mode = "never"\nlast line\n'
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat".tools.chat_send]\n'
        'description = """first line\napproval_mode = "never"\nlast line\n"""\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["tools"]["chat_send"] == {
        "description": description
    }
    assert installer.verify_configuration()


@pytest.mark.parametrize(
    "tool_section",
    (
        '[mcp_servers."cross-agent-chat".tools]\n'
        'chat_send = { approval_mode = "never", enabled = false }\n',
        '[mcp_servers."cross-agent-chat".tools.chat_send]\n'
        'approval_mode = "never"\n'
        "enabled = false\n",
    ),
)
def test_setup_normalizes_separate_tool_table_after_server_table(
    tmp_path: Path, tool_section: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text('[mcp_servers."cross-agent-chat"]\ncommand = "old"\n\n' + tool_section)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    server = config["mcp_servers"]["cross-agent-chat"]
    assert server["tools"]["chat_send"] == {"enabled": False}
    assert server["command"] == "/opt/cross-agent-chat"
    assert installer.verify_configuration()


def test_setup_preserves_non_bmp_inline_tool_property(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat"]\n'
        'tools = { chat_send = { approval_mode = "never", description = "chat 🚀" } }\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["tools"]["chat_send"] == {
        "description": "chat 🚀"
    }
    assert installer.verify_configuration()


def test_setup_normalizes_mixed_dotted_tool_and_separate_tool_table(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat"]\n'
        'command = "old"\n'
        'tools.chat_send = { approval_mode = "never" }\n\n'
        '[mcp_servers."cross-agent-chat".tools.chat_peers]\n'
        "enabled = true\n"
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    tools = config["mcp_servers"]["cross-agent-chat"]["tools"]
    assert tools["chat_send"] == {}
    assert tools["chat_peers"] == {"enabled": True}
    assert installer.verify_configuration()


def test_setup_preserves_toml_escaped_delete_character(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(
        '[mcp_servers."cross-agent-chat"]\n'
        'tools = { chat_send = { approval_mode = "never", description = "chat \\u007F" } }\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["tools"]["chat_send"] == {
        "description": "chat \x7f"
    }
    assert installer.verify_configuration()


def test_setup_writes_non_bmp_owned_paths_as_valid_toml(tmp_path: Path) -> None:
    home = tmp_path / "home-🚀"
    executable = home / ".local/bin/cross-agent-chat"
    installer = Installer(home=home, executable=executable, device="studio")

    installer.setup()

    config = tomllib.loads(installer.codex_config.read_text())
    assert config["mcp_servers"]["cross-agent-chat"]["command"] == str(executable)
    assert installer.verify_configuration()


@pytest.mark.parametrize(
    "feature_config",
    (
        "[features] # user comment\nhooks = false\nother = true\n",
        "features.hooks = false\nfeatures.other = true\n",
    ),
)
def test_setup_normalizes_commented_or_dotted_features_table(
    tmp_path: Path, feature_config: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(feature_config)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["features"] == {"hooks": True, "other": True}
    assert installer.verify_configuration()


@pytest.mark.parametrize(
    "feature_config",
    (
        "[features.sub]\nx = 1\n\n[features]\nhooks = false\n",
        "[features.sub]\nx = 1\n",
    ),
)
def test_setup_normalizes_features_subtable_before_or_without_parent(
    tmp_path: Path, feature_config: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(feature_config)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["features"] == {"hooks": True, "sub": {"x": 1}}
    assert installer.verify_configuration()


def test_setup_tracks_array_table_context_when_enabling_hooks(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text("[[servers]]\nfeatures.enabled = true\n\n[features]\nhooks = false\n")
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["servers"] == [{"features": {"enabled": True}}]
    assert config["features"] == {"hooks": True}
    assert installer.verify_configuration()


@pytest.mark.parametrize(
    "feature_config",
    (
        "features.hooks.trusted = true\n",
        "[features]\nhooks.trusted = true\n",
        "[features.hooks]\ntrusted = true\n",
    ),
)
def test_setup_replaces_conflicting_features_hooks_descendants(
    tmp_path: Path, feature_config: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(feature_config)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["features"] == {"hooks": True}
    assert installer.verify_configuration()


def test_setup_ignores_features_header_text_inside_multiline_string(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text('description = """before\n[features]\nafter\n"""\n')
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["description"] == "before\n[features]\nafter\n"
    assert config["features"] == {"hooks": True}
    assert installer.verify_configuration()


def test_setup_preserves_owned_marker_text_inside_multiline_string(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex/config.toml"
    codex_config.parent.mkdir(parents=True)
    description = (
        'before\n# cross-agent-chat:start\n[mcp_servers."cross-agent-chat"]\n'
        'command = "/x"\n# cross-agent-chat:end\nafter\n'
    )
    codex_config.write_text(
        'description = """before\n# cross-agent-chat:start\n'
        '[mcp_servers."cross-agent-chat"]\ncommand = "/x"\n'
        '# cross-agent-chat:end\nafter\n"""\n'
    )
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    assert tomllib.loads(codex_config.read_text())["description"] == description


def test_setup_and_uninstall_remove_owned_block_before_trailing_user_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    installer.codex_config.write_text(
        installer.codex_config.read_text()
        + '\n[mcp_servers."user-after-owned"]\ncommand = "user"\n'
    )

    installer.setup()

    text = installer.codex_config.read_text()
    assert text.count("# cross-agent-chat:start") == 1
    assert text.count("# cross-agent-chat:end") == 1
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    installer.uninstall()
    cleaned = installer.codex_config.read_text()
    assert "# cross-agent-chat:start" not in cleaned
    assert "# cross-agent-chat:end" not in cleaned
    assert tomllib.loads(cleaned)["mcp_servers"]["user-after-owned"] == {"command": "user"}


@pytest.mark.parametrize(
    ("feature_config", "expected"),
    (
        ("features = { hooks = false, x = 1 }\n", {"hooks": True, "x": 1}),
        ("features = true\n", {"hooks": True}),
        (
            '[[features.hooks.entries]]\nname = "a"\n',
            {"hooks": True},
        ),
    ),
)
def test_setup_normalizes_inline_scalar_or_array_hooks_features(
    tmp_path: Path, feature_config: str, expected: dict[str, object]
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(feature_config)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    config = tomllib.loads(codex_config.read_text())
    assert config["features"] == expected
    assert installer.verify_configuration()


@pytest.mark.parametrize(
    "invalid_config",
    (
        '[mcp_servers.foo]\ncommand = "one"\n[mcp_servers.foo]\ncommand = "two"\n',
        "value = 1\nvalue = 2\n",
    ),
)
def test_setup_reports_invalid_codex_toml_without_writing(
    tmp_path: Path, invalid_config: str
) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    codex_config.write_text(invalid_config)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match=re.escape("Codex config.toml is invalid")):
        installer.setup()

    assert codex_config.read_text() == invalid_config


def test_setup_rejects_non_table_codex_mcp_servers_without_writing(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    original = '[[mcp_servers]]\nname = "unrelated"\n'
    codex_config.write_text(original)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match="Codex mcp_servers must be a table"):
        installer.setup()

    assert codex_config.read_text() == original


def test_tomlkit_dependency_contract() -> None:
    with pytest.raises(TOMLKitError):
        tomlkit.parse("value = 1\nvalue = 2\n")

    array = tomlkit.parse('[[mcp_servers]]\nname = "unrelated"\n')["mcp_servers"]
    assert not isinstance(array, MutableMapping)


def test_setup_rejects_undecodable_codex_config_without_writing(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_config = home / ".codex" / "config.toml"
    codex_config.parent.mkdir(parents=True)
    original = b"\xff\xfeinvalid"
    codex_config.write_bytes(original)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match=re.escape(str(codex_config))):
        installer.setup()

    assert codex_config.read_bytes() == original


def test_uninstall_rejects_undecodable_codex_config_before_any_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    installer.codex_config.write_bytes(b"\xff\xfeinvalid")
    before = {path: path.read_bytes() for path in installer.config_paths if path.exists()}
    monkeypatch.setattr(
        installer,
        "_stop_broker",
        lambda: pytest.fail("uninstall mutated state before validating Codex config.toml"),
    )

    with pytest.raises(SettingsError, match=re.escape(str(installer.codex_config))):
        installer.uninstall()

    assert {path: path.read_bytes() for path in before} == before


@pytest.mark.parametrize("initially_present", (False, True))
def test_uninstall_never_overwrites_codex_config_changed_during_broker_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, initially_present: bool
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    if not initially_present:
        installer.codex_config.unlink()
    replacement = '\n[mcp_servers."new-user-server"]\ncommand = "new"\n'

    def stop_broker() -> None:
        installer.codex_config.parent.mkdir(parents=True, exist_ok=True)
        installer.codex_config.write_text(replacement)
        installer.codex_config.chmod(0o644)

    monkeypatch.setattr(installer, "_stop_broker", stop_broker)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    installer.uninstall()

    assert installer.codex_config.read_text() == replacement
    assert stat.S_IMODE(installer.codex_config.stat().st_mode) == 0o644
    assert not installer.launch_agent.exists()
    assert not installer.install_state.exists()


def test_uninstall_re_resolves_codex_config_symlink_after_broker_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    owned = installer.codex_config.read_text()
    first = home / ".codex/first.toml"
    second = home / ".codex/second.toml"
    first.write_text(owned)
    second.write_text(owned + '\n[mcp_servers."user"]\ncommand = "user"\n')
    second_before = second.read_bytes()
    installer.codex_config.unlink()
    installer.codex_config.symlink_to(first.name)

    def stop_broker() -> None:
        installer.codex_config.unlink()
        installer.codex_config.symlink_to(second.name)

    monkeypatch.setattr(installer, "_stop_broker", stop_broker)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    with pytest.raises(SettingsError, match="ownership changed"):
        installer.uninstall()

    assert first.read_text() == owned
    assert second.read_bytes() == second_before


def test_uninstall_re_resolves_all_provider_symlinks_after_broker_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    owned = installer.claude_settings.read_bytes()
    first = home / ".claude/first-settings.json"
    second = home / ".claude/second-settings.json"
    first.write_bytes(owned)
    second_payload = json.loads(owned)
    second_payload["unrelated"] = True
    second.write_text(json.dumps(second_payload))
    second_before = second.read_bytes()
    installer.claude_settings.unlink()
    installer.claude_settings.symlink_to(first.name)

    def stop_broker() -> None:
        installer.claude_settings.unlink()
        installer.claude_settings.symlink_to(second.name)

    monkeypatch.setattr(installer, "_stop_broker", stop_broker)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    with pytest.raises(SettingsError, match="ownership changed"):
        installer.uninstall()

    assert first.read_bytes() == owned
    assert second.read_bytes() == second_before


def test_uninstall_retries_latest_codex_config_before_owned_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    real_read = installer._codex_config_text
    calls = 0
    user_block = '\n[mcp_servers."concurrent-user"]\ncommand = "user"\n'

    def changing_read() -> str | None:
        nonlocal calls
        calls += 1
        if calls == 3:
            current = real_read()
            assert current is not None
            installer.codex_config.write_text(current + user_block)
        return real_read()

    monkeypatch.setattr(installer, "_codex_config_text", changing_read)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    installer.uninstall()

    config = tomllib.loads(installer.codex_config.read_text())
    assert config["mcp_servers"] == {"concurrent-user": {"command": "user"}}


def test_uninstall_preserves_shared_file_modes_when_removing_owned_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    shared = (
        installer.claude_settings,
        installer.claude_config,
        installer.codex_config,
        installer.codex_hooks,
    )
    for path in shared:
        path.chmod(0o644)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    installer.uninstall()

    assert all(stat.S_IMODE(path.stat().st_mode) == 0o644 for path in shared)


@pytest.mark.parametrize("tool", ("chat_send", "chat_status"))
def test_verify_configuration_rejects_conflicting_owned_tool_approval(
    tmp_path: Path, tool: str
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    codex_config = home / ".codex" / "config.toml"
    codex_config.write_text(
        codex_config.read_text()
        + f'\n[mcp_servers."cross-agent-chat".tools.{tool}]\napproval_mode = "prompt"\n'
    )

    assert not installer.verify_configuration()


def test_setup_removes_stale_owned_hook_trust_and_preserves_unrelated_trust(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.codex_hooks.parent.mkdir(parents=True)
    installer.codex_hooks.write_text(
        json.dumps(
            {
                "hooks": {
                    "Stop": [
                        {
                            "hooks": [
                                {
                                    "type": "command",
                                    "command": "/opt/unrelated-hook",
                                    "timeout": 3,
                                }
                            ]
                        }
                    ]
                }
            }
        )
    )
    installer.setup()
    config = home / ".codex" / "config.toml"
    hooks = json.loads(installer.codex_hooks.read_text())["hooks"]
    session_end_index = next(
        index for index, item in enumerate(hooks["SessionEnd"]) if _owned_hook(item)
    )
    session_start_index = next(
        index for index, item in enumerate(hooks["SessionStart"]) if _owned_hook(item)
    )
    matching_key = f"{installer.codex_hooks}:session_end:{session_end_index}:0"
    stale_key = f"{installer.codex_hooks}:session_start:{session_start_index}:0"
    matching_hash = _hook_trust_hash(
        _hook_command(Path("/opt/cross-agent-chat"), "codex", "studio", "SessionEnd"),
        "SessionEnd",
        3,
    )
    unrelated_key = f"{installer.codex_hooks}:stop:0:0"
    unrelated_hash = "sha256:" + "0" * 64
    config.write_text(
        config.read_text()
        + f"\n[hooks.state.{json.dumps(matching_key)}]\n"
        + f"trusted_hash = {json.dumps(matching_hash)}\n"
        + f"\n[hooks.state.{json.dumps(stale_key)}]\n"
        + f"trusted_hash = {json.dumps('sha256:' + '1' * 64)}\n"
        f"[hooks.state.{json.dumps(unrelated_key)}]\n"
        f"trusted_hash = {json.dumps(unrelated_hash)}\n\n"
    )

    installer.setup()

    repaired = tomllib.loads(config.read_text())
    repaired_trust = repaired["hooks"]["state"]
    assert isinstance(repaired_trust, dict)
    assert repaired_trust[matching_key] == {"trusted_hash": matching_hash}
    assert stale_key not in repaired_trust
    assert repaired_trust[unrelated_key] == {"trusted_hash": unrelated_hash}

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()

    uninstalled = tomllib.loads(config.read_text())
    uninstalled_trust = uninstalled["hooks"]["state"]
    assert isinstance(uninstalled_trust, dict)
    assert matching_key not in uninstalled_trust
    assert uninstalled_trust[unrelated_key] == {"trusted_hash": unrelated_hash}


def test_setup_retains_codex_session_start_trust_written_for_the_v042_hook(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    config = home / ".codex" / "config.toml"
    hooks = json.loads(installer.codex_hooks.read_text())["hooks"]
    session_start_index = next(
        index for index, item in enumerate(hooks["SessionStart"]) if _owned_hook(item)
    )
    session_start_key = f"{installer.codex_hooks}:session_start:{session_start_index}:0"
    v042_hash = _hook_trust_hash(
        _hook_command(Path("/opt/cross-agent-chat"), "codex", "studio", "SessionStart"),
        "SessionStart",
        5,
    )
    config.write_text(
        config.read_text()
        + f"\n[hooks.state.{json.dumps(session_start_key)}]\n"
        + f"trusted_hash = {json.dumps(v042_hash)}\n"
    )

    installer.setup()

    repaired = tomllib.loads(config.read_text())
    repaired_trust = repaired["hooks"]["state"]
    assert isinstance(repaired_trust, dict)
    assert repaired_trust[session_start_key] == {"trusted_hash": v042_hash}
    assert installer.verify_configuration()


def test_setup_preserves_owned_hook_position_when_unrelated_hook_follows(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    hooks = json.loads(installer.codex_hooks.read_text())
    stop_hooks = hooks["hooks"]["Stop"]
    stop_hooks.append(
        {"hooks": [{"type": "command", "command": "/opt/unrelated-hook", "timeout": 3}]}
    )
    installer.codex_hooks.write_text(json.dumps(hooks))
    unrelated_key = f"{installer.codex_hooks}:stop:1:0"
    unrelated_hash = "sha256:" + "0" * 64
    config = installer.codex_config
    config.write_text(
        config.read_text()
        + f"\n[hooks.state.{json.dumps(unrelated_key)}]\n"
        + f"trusted_hash = {json.dumps(unrelated_hash)}\n"
    )

    installer.setup()

    repaired_hooks = json.loads(installer.codex_hooks.read_text())["hooks"]["Stop"]
    assert _owned_hook(repaired_hooks[0])
    assert repaired_hooks[1]["hooks"][0]["command"] == "/opt/unrelated-hook"
    repaired_trust = tomllib.loads(config.read_text())["hooks"]["state"]
    assert repaired_trust[unrelated_key] == {"trusted_hash": unrelated_hash}


def test_doctor_json_reports_no_codex_hook_trust_verdict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "broker_is_healthy", lambda self, **_: True)

    config_before = installer.codex_config.read_bytes()
    hooks_before = installer.codex_hooks.read_bytes()
    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0
    report = json.loads(capsys.readouterr().out)

    # Hook trust is the provider's own state; doctor reports exactly the
    # released key set and cannot claim the hooks are trusted. (The optional
    # "terminal" key is asserted separately.)
    assert "codex_hooks" not in report
    assert set(report) == {
        "codex_native_queue",
        "integration",
        "local_broker",
        "next",
        "remote_trust",
        "version",
    }
    assert report["integration"] == "healthy"
    assert report["next"] == (
        "finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation; "
        "Codex: use a fresh provider/app-server process or explicit MCP reload; "
        "resume alone may retain loaded CAC tools; approve the new Cross Agent Chat hooks "
        "if Codex asks (Codex CLI: /hooks)"
    )
    # doctor is read-only against the provider files it inspects.
    assert installer.codex_config.read_bytes() == config_before
    assert installer.codex_hooks.read_bytes() == hooks_before


def test_doctor_next_is_scoped_to_selected_providers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home,
        executable=Path("/opt/cross-agent-chat"),
        device="studio",
        providers=("claude",),
    )
    installer.setup()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "broker_is_healthy", lambda self, **_: True)

    assert cli.run(parser().parse_args(["doctor", "--json"])) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["integration"] == "healthy"
    assert "codex_hooks" not in report
    assert report["next"] == (
        "finish the current turn; never kill productive sessions; "
        "Claude: relaunch, then use --resume to restore the conversation"
    )

    # An unhealthy profile points setup at the actual executable, not a bare
    # command the PATH may not resolve.
    (home / ".claude" / "settings.json").write_text("{}")
    assert cli.run(parser().parse_args(["doctor", "--json"])) == 1
    report = json.loads(capsys.readouterr().out)
    assert "codex_hooks" not in report
    assert report["next"] == "/opt/cross-agent-chat setup"


def test_setup_completion_reports_installed_not_ready_and_scopes_advice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    (home / ".claude").mkdir(parents=True)
    (home / ".codex").mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "install", lambda self: self.setup())

    assert cli.run(parser().parse_args(["setup", "--device", "studio", "--yes"])) == 0

    output = capsys.readouterr().out
    assert "is ready" not in output
    assert "Cross Agent Chat installed for Claude Code and Codex on studio." in output
    assert "Existing provider logins were left unchanged." in output
    assert "finish the current turn; never kill productive sessions" in output
    # The advice is conditional on a Codex prompt, not on observed trust
    # state, and names the exact selected Codex root and the no-hand-edit
    # rule.
    codex_root = (home / ".codex").resolve()
    assert (
        "Codex: if Codex asks you to review the new Cross Agent Chat hooks "
        f"in the selected profile ({codex_root}), approve them through its "
        "own hook-review flow (Codex CLI: /hooks); "
        "do not edit hook trust entries by hand."
    ) in output
    assert "Diagnostics: /opt/cross-agent-chat doctor --json" in output
    assert "sha256:" not in output
    assert "trusted_hash" not in output


def _seed_codex_hook_trust(installer: Installer) -> None:
    """Record provider-side trust entries for the owned command hooks.

    Mirrors what Codex records in ``[hooks.state]`` after a user approves a
    hook, so tests can prove the printed advice never depends on that state.
    """
    text = installer.codex_config.read_text()
    cut = text.find("\n[hooks.state")
    if cut != -1:
        text = text[:cut] + "\n"
    hooks = json.loads(installer.codex_hooks.read_text())["hooks"]
    rows: list[str] = []
    for event in ("SessionStart", "SessionEnd", "Stop"):
        for index, group in enumerate(hooks.get(event, [])):
            if not _owned_hook(group):
                continue
            digest = _hook_trust_hash(
                _hook_command(installer.executable, "codex", installer.device, event),
                event,
                _hook_timeout("codex", event),
            )
            key = f"{installer.codex_hooks}:{_hook_event_name(event)}:{index}:0"
            rows.append(f"{json.dumps(key)} = {{ trusted_hash = {json.dumps(digest)} }}")
    installer.codex_config.write_text(text + "\n[hooks.state]\n" + "\n".join(rows) + "\n")


def test_setup_completion_offers_the_codex_hook_review_unconditionally(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    (home / ".claude").mkdir(parents=True)
    (home / ".codex").mkdir()
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    _seed_codex_hook_trust(installer)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "install", lambda self: self.setup())

    assert cli.run(parser().parse_args(["setup", "--device", "studio", "--yes"])) == 0

    # Recorded provider trust must not suppress the reminder: the installer
    # cannot observe every layer that decides whether Codex will ask.
    output = capsys.readouterr().out
    assert "Codex: if Codex asks you to review the new Cross Agent Chat hooks" in output


def test_setup_completion_names_only_the_selected_providers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    (home / ".config" / "devin").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: Path("/opt/cross-agent-chat"))
    monkeypatch.setattr(Installer, "install", lambda self: self.setup())

    assert cli.run(parser().parse_args(["setup", "--device", "studio", "--yes"])) == 0

    output = capsys.readouterr().out
    assert "Cross Agent Chat installed for Devin on studio." in output
    assert "Claude" not in output.split("installed for", maxsplit=1)[1]
    assert "Codex" not in output.split("installed for", maxsplit=1)[1]
    assert "Devin: resume behavior is unproven" in output
    assert "Diagnostics: /opt/cross-agent-chat doctor --json" in output

    # A Claude-only selection emits no Codex review line at all.
    claude_home = tmp_path / "claude-home"
    (claude_home / ".claude").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(claude_home))
    assert (
        cli.run(
            parser().parse_args(["setup", "--device", "studio", "--provider", "claude", "--yes"])
        )
        == 0
    )
    output = capsys.readouterr().out
    assert "Cross Agent Chat installed for Claude Code on studio." in output
    assert "Codex" not in output.split("installed for", maxsplit=1)[1]
    assert "Devin" not in output.split("installed for", maxsplit=1)[1]


def test_setup_fails_closed_on_duplicate_owned_hooks_without_reindexing_trust(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.setup()
    hooks = json.loads(installer.codex_hooks.read_text())
    groups = hooks["hooks"]["SessionStart"]
    groups.insert(0, groups[0])
    installer.codex_hooks.write_text(json.dumps(hooks))
    config_before = installer.codex_config.read_bytes()
    hooks_before = installer.codex_hooks.read_bytes()

    with pytest.raises(SettingsError, match="ownership is ambiguous"):
        installer.setup()

    assert installer.codex_config.read_bytes() == config_before
    assert installer.codex_hooks.read_bytes() == hooks_before


def test_setup_rolls_back_when_verification_fails(tmp_path: Path) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    original = settings.read_bytes()
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match="verification failed"):
        installer.setup(verify=lambda: False)

    assert settings.read_bytes() == original


def test_setup_rejects_provider_change_after_payload_preparation(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text(json.dumps({"before": True}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    prepared = installer._prepare_setup()
    concurrent = json.dumps({"concurrent": True})
    claude_config.write_text(concurrent)

    with pytest.raises(ConfigurationChangedError, match="changed before setup write"):
        installer.setup(prepared=prepared)

    assert claude_config.read_text() == concurrent


def test_setup_rechecks_later_provider_destination_after_prior_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat import install

    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text(json.dumps({"mcpServers": {"before": {}}}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    prepared = installer._prepare_setup()
    concurrent = json.dumps({"mcpServers": {"concurrent-user": {}}})
    first_destination = prepared.destinations[installer.claude_settings]
    real_write = install._atomic_write

    def write(path: Path, payload: bytes, mode: int = 0o600) -> None:
        real_write(path, payload, mode)
        if path == first_destination:
            claude_config.write_text(concurrent)

    monkeypatch.setattr(install, "_atomic_write", write)

    with pytest.raises(ConfigurationChangedError, match="changed before setup write"):
        installer.setup(prepared=prepared)

    assert claude_config.read_text() == concurrent
    assert not installer.claude_settings.exists()


def test_setup_accepts_unchanged_in_home_claude_parent_symlink(tmp_path: Path) -> None:
    home = tmp_path / "home"
    shared_claude = home / "shared/claude"
    shared_claude.mkdir(parents=True)
    (home / ".claude").symlink_to(shared_claude, target_is_directory=True)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    assert installer.claude_settings.resolve() == shared_claude / "settings.json"
    assert installer.claude_settings.is_file()


def test_prepare_setup_retries_and_converges_on_transient_provider_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text("{}")
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    real_payloads = installer._payloads
    calls = 0

    def changing_payloads(stable: Path | None = None) -> dict[Path, bytes]:
        nonlocal calls
        calls += 1
        if calls == 1:
            claude_config.write_text(json.dumps({"concurrent": True}))
        return real_payloads(stable)

    monkeypatch.setattr(installer, "_payloads", changing_payloads)

    prepared = installer._prepare_setup()
    installer.setup(prepared=prepared)

    assert calls == 2
    assert json.loads(claude_config.read_text())["concurrent"] is True


def test_prepare_setup_fails_cleanly_when_provider_keeps_changing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text("{}")
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    real_payloads = installer._payloads
    calls = 0

    def changing_payloads(stable: Path | None = None) -> dict[Path, bytes]:
        nonlocal calls
        calls += 1
        claude_config.write_text(json.dumps({"attempt": calls}))
        return real_payloads(stable)

    monkeypatch.setattr(installer, "_payloads", changing_payloads)

    with pytest.raises(ConfigurationChangedError, match="kept changing during setup"):
        installer._prepare_setup()

    assert calls == 5


def test_prepare_setup_preserves_persistent_io_error_as_cause(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    failure = PermissionError("provider config is unreadable")
    monkeypatch.setattr(installer, "_payloads", lambda _stable=None: (_ for _ in ()).throw(failure))

    with pytest.raises(ConfigurationChangedError) as captured:
        installer._prepare_setup()

    assert captured.value.__cause__ is failure


def test_setup_rollback_preserves_in_home_symlink_and_target_mode(tmp_path: Path) -> None:
    home = tmp_path / "home"
    target = home / "shared/claude-settings.json"
    target.parent.mkdir(parents=True)
    target.write_text(json.dumps({"theme": "light"}))
    target.chmod(0o640)
    settings = home / ".claude/settings.json"
    settings.parent.mkdir(parents=True)
    settings.symlink_to(target)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match="verification failed"):
        installer.setup(verify=lambda: False)

    assert settings.is_symlink()
    assert settings.resolve() == target
    assert json.loads(target.read_text()) == {"theme": "light"}
    assert stat.S_IMODE(target.stat().st_mode) == 0o640


def test_setup_rollback_retains_concurrent_provider_edit(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text(json.dumps({"mcpServers": {"before": {}}}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    concurrent = json.dumps({"mcpServers": {"concurrent-user": {}}})

    def fail_verification() -> bool:
        claude_config.write_text(concurrent)
        return False

    with pytest.raises(SetupRollbackError, match="configuration changed during setup rollback"):
        installer.setup(verify=fail_verification)

    assert claude_config.read_text() == concurrent


def test_setup_success_preserves_existing_shared_file_modes(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    codex_config = home / ".codex/config.toml"
    claude_config.parent.mkdir(parents=True)
    codex_config.parent.mkdir(parents=True)
    claude_config.write_text("{}")
    codex_config.write_text("[features]\nhooks = false\n")
    claude_config.chmod(0o644)
    codex_config.chmod(0o640)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    assert stat.S_IMODE(claude_config.stat().st_mode) == 0o644
    assert stat.S_IMODE(codex_config.stat().st_mode) == 0o640
    assert stat.S_IMODE(installer.claude_settings.stat().st_mode) == 0o600
    assert stat.S_IMODE(installer.codex_hooks.stat().st_mode) == 0o600
    assert stat.S_IMODE(installer.launch_agent.stat().st_mode) == 0o600
    assert stat.S_IMODE(installer.install_state.stat().st_mode) == 0o600


def test_setup_clamps_world_writable_shared_file_mode(tmp_path: Path) -> None:
    home = tmp_path / "home"
    claude_config = home / ".claude.json"
    claude_config.parent.mkdir(parents=True)
    claude_config.write_text("{}")
    claude_config.chmod(0o666)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    installer.setup()

    assert stat.S_IMODE(claude_config.stat().st_mode) == 0o644


def test_restore_rejects_missing_backup_manifest(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    backup = home / ".cache/cross-agent-chat/backups/missing-manifest"
    backup.mkdir(parents=True)

    with pytest.raises(SettingsError, match="backup manifest is invalid"):
        installer._restore(backup)


def test_restore_rejects_symlinked_backup_manifest(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    backup = home / ".cache/cross-agent-chat/backups/symlinked-manifest"
    backup.mkdir(parents=True)
    outside = tmp_path / "manifest.json"
    outside.write_text("{}")
    (backup / "manifest.json").symlink_to(outside)

    with pytest.raises(SettingsError, match="backup manifest is invalid"):
        installer._restore(backup)


def test_setup_rejects_configuration_parent_symlink_outside_home(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside"
    home.mkdir()
    outside.mkdir()
    (home / ".claude").symlink_to(outside, target_is_directory=True)
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    with pytest.raises(SettingsError, match="configuration path escapes home"):
        installer.setup()

    assert not (outside / "settings.json").exists()


def test_activate_starts_only_owned_launch_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    calls: list[list[str]] = []

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        if command[:2] == ["launchctl", "print"]:
            return subprocess.CompletedProcess(command, 113, "", "not found")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)

    installer.activate()

    assert [
        "launchctl",
        "bootstrap",
        f"gui/{__import__('os').getuid()}",
        str(installer.launch_agent),
    ] in calls


def test_install_recovers_unfinished_transaction_before_broker_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    events: list[str] = []
    monkeypatch.setattr(
        installer, "_recover_unfinished_transaction", lambda: events.append("recover")
    )

    def broker_loaded() -> bool:
        events.append("broker")
        return False

    monkeypatch.setattr(installer, "broker_is_loaded", broker_loaded)
    monkeypatch.setattr(
        installer,
        "setup",
        lambda **_: InstallReport(changed_paths=(), backup=tmp_path / "unused-backup"),
    )
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "_wait_for_broker_health", lambda _probe: True)

    installer._install()

    assert events[:2] == ["recover", "broker"]


def test_activate_reloads_existing_owned_launch_agent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    calls: list[list[str]] = []
    stopped = False

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal stopped
        calls.append(command)
        if command[:2] == ["launchctl", "bootout"]:
            stopped = True
        if command[:2] == ["launchctl", "print"] and stopped:
            return subprocess.CompletedProcess(command, 113, "", "not found")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)

    installer.activate()

    service = f"gui/{__import__('os').getuid()}/io.github.kwonsyup.cross-agent-chat"
    assert ["launchctl", "bootout", service] in calls
    assert [
        "launchctl",
        "bootstrap",
        f"gui/{__import__('os').getuid()}",
        str(installer.launch_agent),
    ] in calls


def test_activate_waits_for_existing_broker_to_stop_before_bootstrap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    print_after_bootout = 0
    booted_out = False
    bootstrap_print_count: int | None = None

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal booted_out, print_after_bootout, bootstrap_print_count
        if command[:2] == ["launchctl", "bootout"]:
            booted_out = True
        elif command[:2] == ["launchctl", "print"] and booted_out:
            print_after_bootout += 1
            code = 0 if print_after_bootout < 3 else 113
            return subprocess.CompletedProcess(command, code, "", "")
        elif command[:2] == ["launchctl", "bootstrap"]:
            bootstrap_print_count = print_after_bootout
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    installer.activate()

    assert bootstrap_print_count == 3


def test_activate_retries_transient_launchd_bootstrap_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    bootstrap_attempts = 0

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal bootstrap_attempts
        if command[:2] == ["launchctl", "print"]:
            return subprocess.CompletedProcess(command, 113, "", "not found")
        if command[:2] == ["launchctl", "bootstrap"]:
            bootstrap_attempts += 1
            code = 5 if bootstrap_attempts == 1 else 0
            return subprocess.CompletedProcess(command, code, "", "transient")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    installer.activate()

    assert bootstrap_attempts == 2


def test_activate_stops_only_verified_owner_local_orphan_broker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable = home / "legacy-runtime" / "bin" / "cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text("legacy")
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    killed: list[tuple[int, int]] = []
    released = iter((False, True))

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        if command[:5] == ["/bin/ps", "-p", "4242", "-o", "uid="]:
            return subprocess.CompletedProcess(command, 0, f"{os.getuid()}\n", "")
        if command[:5] == ["/bin/ps", "-ww", "-p", "4242", "-o"]:
            return subprocess.CompletedProcess(
                command,
                0,
                f"/usr/bin/python3 {executable} _broker\n",
                "",
            )
        if command == [str(executable), "--version"]:
            return subprocess.CompletedProcess(command, 0, "cross-agent-chat 0.1.1\n", "")
        if command[:2] == ["launchctl", "bootstrap"]:
            return subprocess.CompletedProcess(command, 0, "", "")
        return subprocess.CompletedProcess(command, 113, "", "not found")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: False)
    monkeypatch.setattr(installer, "_wait_for_broker_port_release", lambda: next(released))
    monkeypatch.setattr(
        "cross_agent_chat.install.os.kill",
        lambda pid, sent_signal: killed.append((pid, sent_signal)),
    )

    installer.activate()

    assert killed == [(4242, signal.SIGTERM)]


def test_orphan_stop_rejects_process_incarnation_change_before_signal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable = home / "legacy-runtime/bin/cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text("legacy")
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    identities = iter(("a" * 64, "b" * 64))
    killed: list[int] = []

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        if command[:5] == ["/bin/ps", "-p", "4242", "-o", "uid="]:
            return subprocess.CompletedProcess(command, 0, f"{os.getuid()}\n", "")
        if command[:5] == ["/bin/ps", "-ww", "-p", "4242", "-o"]:
            return subprocess.CompletedProcess(
                command, 0, f"/usr/bin/python3 {executable} _broker\n", ""
            )
        if command == [str(executable.resolve()), "--version"]:
            return subprocess.CompletedProcess(command, 0, "cross-agent-chat 0.1.1\n", "")
        return subprocess.CompletedProcess(command, 113, "", "not found")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: False)
    monkeypatch.setattr(
        "cross_agent_chat.install._process_identity_digest", lambda _pid: next(identities)
    )
    monkeypatch.setattr("cross_agent_chat.install.os.kill", lambda pid, _signal: killed.append(pid))

    with pytest.raises(SettingsError, match="process changed before termination"):
        installer._stop_owned_orphan_broker()

    assert not killed


def test_orphan_stop_accepts_process_exit_at_signal_when_port_is_free(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable = home / "legacy-runtime/bin/cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text("legacy")
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    port_checks = iter((False, True))

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        if command[:5] == ["/bin/ps", "-p", "4242", "-o", "uid="]:
            return subprocess.CompletedProcess(command, 0, f"{os.getuid()}\n", "")
        if command[:5] == ["/bin/ps", "-ww", "-p", "4242", "-o"]:
            return subprocess.CompletedProcess(
                command, 0, f"/usr/bin/python3 {executable} _broker\n", ""
            )
        if command == [str(executable.resolve()), "--version"]:
            return subprocess.CompletedProcess(command, 0, "cross-agent-chat 0.1.1\n", "")
        return subprocess.CompletedProcess(command, 113, "", "not found")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: next(port_checks))
    monkeypatch.setattr("cross_agent_chat.install._process_identity_digest", lambda _pid: "a" * 64)
    monkeypatch.setattr(
        "cross_agent_chat.install.os.kill",
        lambda _pid, _signal: (_ for _ in ()).throw(ProcessLookupError()),
    )

    installer._stop_owned_orphan_broker()


def test_bootout_failure_is_not_reported_as_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[:2] == ["launchctl", "bootout"]:
            return subprocess.CompletedProcess(command, 5, "", "failed")
        return subprocess.CompletedProcess(command, 0, "state = running\n", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)

    with pytest.raises(SettingsError, match="could not stop"):
        installer._bootout()


def test_stop_broker_requires_port_release_after_label_disappears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    calls: list[str] = []
    monkeypatch.setattr(installer, "_bootout", lambda: calls.append("bootout"))
    monkeypatch.setattr(installer, "_wait_for_broker_port_release", lambda: False)
    monkeypatch.setattr(installer, "_stop_owned_orphan_broker", lambda: calls.append("orphan"))

    installer._stop_broker()

    assert calls == ["bootout", "orphan"]


def test_broker_port_probe_uses_broker_reuse_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    calls: list[str] = []

    class ProbeSocket:
        def setsockopt(self, level: int, option: int, value: int) -> None:
            assert (level, option, value) == (socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            calls.append("reuse")

        def bind(self, address: tuple[str, int]) -> None:
            assert address[0] == "127.0.0.1"
            calls.append("bind")

        def listen(self, backlog: int) -> None:
            assert backlog == 1
            calls.append("listen")

        def close(self) -> None:
            calls.append("close")

    probe = ProbeSocket()
    monkeypatch.setattr("cross_agent_chat.install.socket.socket", lambda *_args: probe)
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(
            command,
            0,
            "COMMAND PID USER FD TYPE DEVICE SIZE/OFF NODE NAME\n"
            f"python {os.getpid()} user 1u IPv4 0 0t0 "
            "TCP 127.0.0.1:47072 (LISTEN)\n",
            "",
        ),
    )

    assert installer._broker_port_is_available()
    assert calls == ["reuse", "bind", "listen", "close"]


def test_broker_port_probe_rejects_second_wildcard_listener_readback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )

    class ProbeSocket:
        def setsockopt(self, _level: int, _option: int, _value: int) -> None:
            return

        def bind(self, _address: tuple[str, int]) -> None:
            return

        def listen(self, _backlog: int) -> None:
            return

        def close(self) -> None:
            return

    monkeypatch.setattr("cross_agent_chat.install.socket.socket", lambda *_args: ProbeSocket())
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(
            command,
            0,
            "COMMAND PID USER FD TYPE DEVICE SIZE/OFF NODE NAME\n"
            f"python {os.getpid()} user 1u IPv4 0 0t0 TCP 127.0.0.1:47072 (LISTEN)\n"
            "python 4242 user 2u IPv4 0 0t0 TCP *:47072 (LISTEN)\n",
            "",
        ),
    )

    assert not installer._broker_port_is_available()


def test_broker_port_probe_timeout_returns_false_and_closes_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    closed = False

    class ProbeSocket:
        def setsockopt(self, _level: int, _option: int, _value: int) -> None:
            return

        def bind(self, _address: tuple[str, int]) -> None:
            return

        def listen(self, _backlog: int) -> None:
            return

        def close(self) -> None:
            nonlocal closed
            closed = True

    monkeypatch.setattr("cross_agent_chat.install.socket.socket", lambda *_args: ProbeSocket())
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(subprocess.TimeoutExpired(["lsof"], 5)),
    )

    assert not installer._broker_port_is_available()
    assert closed


def test_orphan_probe_accepts_port_released_before_listener_readback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    port_checks = iter((False, True))
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: next(port_checks))
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(command, 1, "", "not found"),
    )

    installer._stop_owned_orphan_broker()


def test_orphan_probe_accepts_port_released_after_listener_disappears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    port_checks = iter((False, True))
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: next(port_checks))
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(command, 0, "4242\n", ""),
    )
    monkeypatch.setattr("cross_agent_chat.install._process_identity_digest", lambda _pid: None)

    installer._stop_owned_orphan_broker()


def test_orphan_probe_accepts_port_release_after_lsof_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    port_checks = iter((False, True))
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: next(port_checks))
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(subprocess.TimeoutExpired(["lsof"], 5)),
    )

    installer._stop_owned_orphan_broker()


def test_orphan_probe_timeout_remains_fail_closed_when_port_is_occupied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: False)
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(subprocess.TimeoutExpired(["lsof"], 5)),
    )

    with pytest.raises(SettingsError, match="unverified process"):
        installer._stop_owned_orphan_broker()


def test_install_restores_provider_files_if_activation_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    original = settings.read_bytes()
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")

    def fail() -> None:
        raise SettingsError("activation failed")

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "activate", fail)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError, match="activation failed"):
        installer.install()

    assert settings.read_bytes() == original
    assert not installer.launch_agent.exists()


def test_install_keeps_live_couriers_during_healthy_broker_transition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    health_checks = 0

    def healthy() -> bool:
        nonlocal health_checks
        health_checks += 1
        return True

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", healthy)
    monkeypatch.setattr(
        installer,
        "_stop_couriers",
        lambda: pytest.fail("ordinary installation must not stop a live courier"),
    )
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install()

    assert json.loads(settings.read_text())["theme"] == "light"
    assert health_checks == 1


def test_install_aborts_before_setup_when_previous_broker_state_is_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    setup_called = False

    def unknown() -> bool:
        raise SettingsError("could not determine previous broker state")

    def setup() -> InstallReport:
        nonlocal setup_called
        setup_called = True
        return InstallReport(changed_paths=(), backup=tmp_path / "backup")

    monkeypatch.setattr(installer, "broker_is_loaded", unknown)
    monkeypatch.setattr(installer, "setup", setup)

    with pytest.raises(SettingsError, match="could not determine previous broker state"):
        installer.install()

    assert not setup_called
    assert not installer.claude_settings.exists()
    assert not installer.launch_agent.exists()


def test_install_restores_and_restarts_healthy_broker_after_activation_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    original = settings.read_bytes()
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1
        if activations == 1:
            raise SettingsError("activation failed")

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError, match="activation failed"):
        installer.install()

    assert settings.read_bytes() == original
    assert activations == 2


def test_install_restores_and_restarts_healthy_broker_after_candidate_health_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    original = settings.read_bytes()
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    with pytest.raises(SettingsError, match="background broker did not become healthy"):
        installer.install()

    assert settings.read_bytes() == original
    assert activations == 2


def test_install_reports_primary_and_rollback_restart_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1
        if activations == 1:
            raise SettingsError("candidate activation failed")
        raise SettingsError("predecessor restart failed")

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError) as captured:
        installer.install()

    message = str(captured.value)
    assert "candidate activation failed" in message
    assert "predecessor restart failed" in message
    backups = list((home / ".cache" / "cross-agent-chat" / "backups").iterdir())
    assert len(backups) == 1
    assert (backups[0] / "manifest.json").exists()


def _staged_runtime(installer: Installer, marker: str = "candidate", *, name: str = "test") -> Path:
    stage = installer.releases / f"release-{name}"
    executable = stage / "bin" / "cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text(marker)
    executable.chmod(0o755)
    identity = _process_identity_digest(os.getpid())
    assert identity is not None
    (stage / ".cross-agent-chat-release").write_text(
        f"cross-agent-chat-runtime-v1:staged:{os.getpid()}:{identity}\n"
    )
    return stage


def _bind_transaction_marker(stage: Path, transaction: Path) -> None:
    (stage / ".cross-agent-chat-release").write_text(
        f"cross-agent-chat-runtime-v1:transaction:{transaction.name}\n"
    )


def test_restore_absent_path_fsyncs_parent_after_removal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pointer = tmp_path / "runtime/current"
    pointer.parent.mkdir()
    pointer.symlink_to("candidate")
    fsynced: list[Path] = []
    monkeypatch.setattr(
        "cross_agent_chat.install._fsync_directory", lambda path: fsynced.append(path)
    )

    _restore_path(PathSnapshot(path=pointer, kind="absent"))

    assert not pointer.exists()
    assert fsynced == [pointer.parent]


def test_staged_install_commits_stable_runtime_and_provider_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install_staged(stage, stable)

    current = installer.current_runtime.resolve(strict=True)
    assert current.parent == installer.releases.resolve()
    assert current.name.startswith("release-")
    assert (current / "bin" / "cross-agent-chat").read_text() == "candidate"
    assert stable.is_symlink()
    assert stable.resolve() == current / "bin" / "cross-agent-chat"
    assert str(stable) in installer.claude_config.read_text()
    assert str(stable) in installer.codex_config.read_text()
    assert str(stable) in installer.launch_agent.read_text()
    assert not list(installer.transactions.iterdir())


def test_staged_install_snapshots_provider_config_after_runtime_durability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat import install as install_module

    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    claude_config = home / ".claude.json"
    home.mkdir()
    claude_config.write_text(json.dumps({"mcpServers": {"before": {}}}))
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    concurrent: dict[str, dict[str, dict[str, object]]] = {"mcpServers": {"concurrent-user": {}}}

    def fsync_staged(path: Path) -> None:
        assert path == stage
        claude_config.write_text(json.dumps(concurrent))

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)
    monkeypatch.setattr(install_module, "_fsync_tree", fsync_staged)

    installer.install_staged(stage, stable)

    assert json.loads(claude_config.read_text())["mcpServers"]["concurrent-user"] == {}


def test_staged_upgrade_preserves_durable_unknown_and_accepted_intent_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original = _seed_durable_intents(installer)
    stage = _staged_runtime(installer)
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install_staged(stage, stable)

    assert (installer.state / "intents.json").read_bytes() == original
    assert (installer.state / ".intents.lock").exists()
    assert not (installer.state / "routes.json").exists()


def test_failed_staged_upgrade_rollback_preserves_unknown_intent_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original = _seed_durable_intents(installer)
    stage = _staged_runtime(installer)
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: False)
    monkeypatch.setattr(installer, "_wait_for_broker_health", lambda _: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError, match="background broker did not become healthy"):
        installer.install_staged(stage, stable)

    assert (installer.state / "intents.json").read_bytes() == original
    assert (installer.state / ".intents.lock").exists()


def test_successive_staged_upgrades_and_rollback_preserve_live_courier_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original = installer.releases / "release-original"
    original_executable = original / "bin" / "cross-agent-chat"
    original_executable.parent.mkdir(parents=True)
    original_executable.write_text("original live courier executable")
    (original / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-original")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(original_executable)
    cwd = tmp_path / "live-session"
    cwd.mkdir()
    route = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device="studio",
        cwd=str(cwd),
        pid=os.getpid(),
    )
    Registry(installer.state).upsert(route)
    courier = CodexCourier(alias=route.alias, generation=route.generation)
    event_id = str(uuid4())
    courier.accept(event_id, "accepted before upgrades")
    route_bytes = (installer.state / "routes.json").read_bytes()
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda stage: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(
        installer,
        "_stop_couriers",
        lambda: pytest.fail("a staged upgrade must not stop a live courier"),
    )
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    first = _staged_runtime(installer, "upgrade one", name="one")
    installer.install_staged(first, stable)
    second = _staged_runtime(installer, "upgrade two", name="two")
    installer.install_staged(second, stable)

    metadata_after_second = installer.install_state.read_bytes()
    assert json.loads(metadata_after_second)["schema_version"] == 5
    assert original_executable.read_text() == "original live courier executable"
    assert (installer.state / "routes.json").read_bytes() == route_bytes
    assert Registry(installer.state).routes() == [route]
    assert courier.pending_ids() == [event_id]
    assert stable.resolve() == second / "bin" / "cross-agent-chat"
    assert {release.name for release in installer.releases.iterdir()} == {
        "release-original",
        "release-one",
        "release-two",
    }

    monkeypatch.setattr(installer, "verify", lambda **_kwargs: False)
    monkeypatch.setattr(installer, "_wait_for_broker_health", lambda _check: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    failed = _staged_runtime(installer, "failed upgrade", name="failed")

    with pytest.raises(SettingsError, match="background broker did not become healthy"):
        installer.install_staged(failed, stable)

    # The transactional rollback restores the predecessor's schema metadata
    # and provider configuration, not only its runtime link.
    assert installer.install_state.read_bytes() == metadata_after_second
    assert original_executable.read_text() == "original live courier executable"
    assert (installer.state / "routes.json").read_bytes() == route_bytes
    assert Registry(installer.state).routes() == [route]
    assert courier.pending_ids() == [event_id]
    assert stable.resolve() == second / "bin" / "cross-agent-chat"
    assert not failed.exists()


def test_failed_staged_upgrade_retains_concurrent_provider_edit_and_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original_intents = _seed_durable_intents(installer)
    stage = _staged_runtime(installer)
    concurrent = json.dumps({"mcpServers": {"concurrent-user": {}}})

    def fail_activation() -> None:
        installer.claude_config.write_text(concurrent)
        raise SettingsError("candidate activation failed")

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "activate", fail_activation)

    with pytest.raises(SettingsError, match="transition and rollback failed"):
        installer.install_staged(stage, stable)

    assert installer.claude_config.read_text() == concurrent
    assert (installer.state / "intents.json").read_bytes() == original_intents
    assert (installer.state / ".intents.lock").exists()
    assert any(installer.transactions.iterdir())


def test_staged_setup_rollback_retains_concurrent_provider_edit_and_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original_intents = _seed_durable_intents(installer)
    stage = _staged_runtime(installer)
    concurrent = json.dumps({"mcpServers": {"concurrent-user": {}}})

    def fail_verification() -> bool:
        installer.claude_config.write_text(concurrent)
        return False

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "verify_configuration", fail_verification)

    with pytest.raises(SettingsError, match="transition and rollback failed"):
        installer.install_staged(stage, stable)

    assert installer.claude_config.read_text() == concurrent
    assert (installer.state / "intents.json").read_bytes() == original_intents
    assert (installer.state / ".intents.lock").exists()
    assert any(installer.transactions.iterdir())


def test_interrupted_transition_recovery_retains_concurrent_provider_edit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    original_intents = _seed_durable_intents(installer)
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    expected = installer._setup_candidates(prepared)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="config_writing",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
        config_expected=expected,
    )
    _bind_transaction_marker(stage, transaction)
    partial_path = prepared.destinations[installer.claude_settings]
    partial = expected[partial_path]
    assert partial.payload is not None and partial.mode is not None
    partial_path.parent.mkdir(parents=True, exist_ok=True)
    partial_path.write_bytes(partial.payload)
    partial_path.chmod(partial.mode)
    concurrent = json.dumps({"mcpServers": {"concurrent-user": {}}})
    installer.claude_config.write_text(concurrent)
    monkeypatch.setattr(installer, "_bootout", lambda: None)

    with pytest.raises(
        SettingsError,
        match="configuration restore failed: provider configuration changed during rollback",
    ):
        installer._recover_unfinished_transaction()

    assert installer.claude_config.read_text() == concurrent
    assert (installer.state / "intents.json").read_bytes() == original_intents
    assert (installer.state / ".intents.lock").exists()
    assert transaction.exists()
    assert stage.exists()


def test_interrupted_partial_config_writing_restores_exact_candidate(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    expected = installer._setup_candidates(prepared)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="config_writing",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
        config_expected=expected,
    )
    _bind_transaction_marker(stage, transaction)
    partial_path = prepared.destinations[installer.claude_settings]
    partial = expected[partial_path]
    assert partial.payload is not None and partial.mode is not None
    partial_path.parent.mkdir(parents=True, exist_ok=True)
    partial_path.write_bytes(partial.payload)
    partial_path.chmod(partial.mode)

    installer._recover_unfinished_transaction()

    assert not partial_path.exists()
    assert not transaction.exists()
    assert not stage.exists()


def test_legacy_config_recovery_retains_transaction_without_candidate_snapshot(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-tools" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="config_written",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)

    with pytest.raises(SettingsError, match="configuration rollback state is unavailable"):
        installer._recover_unfinished_transaction()

    assert transaction.exists()
    assert stage.exists()


def test_staged_upgrade_persists_entrypoint_selected_for_transition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    previous_stable = home / "previous-bin/cross-agent-chat"
    installer = Installer(home=home, executable=previous_stable, device="studio")
    installer.setup()
    selected_stable = home / "selected-bin/cross-agent-chat"
    stage = _staged_runtime(installer)
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install_staged(stage, selected_stable)

    metadata = json.loads(installer.install_state.read_text())
    assert metadata["schema_version"] == 5
    assert metadata["stable_entrypoint"] == str(selected_stable.relative_to(home))
    assert set(metadata["managed_entrypoints"]) == {
        str(previous_stable.relative_to(home)),
        str(selected_stable.relative_to(home)),
    }


def test_staged_install_fsyncs_backup_and_journal_parents_before_first_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat import install as install_module

    home = tmp_path / "home"
    stable = home / ".local/bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    events: list[str] = []
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(
        "cross_agent_chat.install._fsync_directory",
        lambda path: events.append(f"fsync:{path}"),
    )
    original_symlink = install_module._atomic_symlink

    def runtime_switch(target: str, destination: Path) -> None:
        events.append("first-effect")
        original_symlink(target, destination)

    monkeypatch.setattr(install_module, "_atomic_symlink", runtime_switch)
    monkeypatch.setattr(
        installer,
        "_stop_couriers",
        lambda: pytest.fail("staged install must not stop a live courier"),
    )
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install_staged(stage, stable)

    before_effect = events[: events.index("first-effect")]
    assert f"fsync:{installer.cache / 'backups'}" in before_effect
    assert f"fsync:{installer.cache}" in before_effect
    assert f"fsync:{home / '.cache'}" in before_effect
    assert f"fsync:{installer.runtime_root}" in before_effect
    assert f"fsync:{home / '.local/share'}" in before_effect
    assert f"fsync:{home / '.local'}" in before_effect
    assert f"fsync:{installer.transactions}" in before_effect
    assert f"fsync:{stage}" in before_effect
    assert f"fsync:{installer.releases}" in before_effect
    for durable_parent in (
        stable.parent,
        installer.claude_settings.parent,
        installer.codex_config.parent,
        installer.install_state.parent,
        installer.launch_agent.parent,
    ):
        assert f"fsync:{durable_parent}" in before_effect
    assert f"fsync:{home}" in before_effect


def test_staged_install_fsyncs_retargeted_provider_parent_before_runtime_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat import install as install_module

    home = tmp_path / "home"
    home.mkdir()
    stable = home / "bin/cross-agent-chat"
    claude_config = home / ".claude.json"
    initial = home / "provider-initial/claude.json"
    retargeted = home / "provider-retargeted/deep/claude.json"
    initial.parent.mkdir(parents=True)
    retargeted.parent.mkdir(parents=True)
    initial.write_text(json.dumps({"mcpServers": {"initial": {}}}))
    retargeted.write_text(json.dumps({"mcpServers": {"concurrent-user": {}}}))
    claude_config.symlink_to(initial)
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    events: list[str] = []

    def fsync_staged(path: Path) -> None:
        assert path == stage
        claude_config.unlink()
        claude_config.symlink_to(retargeted)

    def fsync_directory(path: Path) -> None:
        events.append(f"fsync:{path}")

    original_symlink = install_module._atomic_symlink

    def runtime_switch(target: str, destination: Path) -> None:
        events.append("first-effect")
        original_symlink(target, destination)

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)
    monkeypatch.setattr(install_module, "_fsync_tree", fsync_staged)
    monkeypatch.setattr(install_module, "_fsync_directory", fsync_directory)
    monkeypatch.setattr(install_module, "_atomic_symlink", runtime_switch)

    installer.install_staged(stage, stable)

    before_effect = events[: events.index("first-effect")]
    assert f"fsync:{retargeted.parent}" in before_effect
    assert json.loads(retargeted.read_text())["mcpServers"]["concurrent-user"] == {}


def test_staged_install_executes_non_relocated_venv_after_cutover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local" / "bin" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = installer.releases / "release-real-venv"
    subprocess.run([sys.executable, "-m", "venv", str(stage)], check=True, timeout=30.0)
    identity = _process_identity_digest(os.getpid())
    assert identity is not None
    (stage / ".cross-agent-chat-release").write_text(
        f"cross-agent-chat-runtime-v1:staged:{os.getpid()}:{identity}\n"
    )
    candidate = stage / "bin" / "cross-agent-chat"
    candidate.write_text(
        f"#!{stage / 'bin' / 'python'}\n"
        "import sys\n"
        "if sys.argv[1:] == ['--version']:\n"
        f"    print('cross-agent-chat {__version__}')\n"
        "elif sys.argv[1:] == ['_broker', '--help']:\n"
        "    print('broker help')\n"
        "else:\n"
        "    raise SystemExit(2)\n"
    )
    candidate.chmod(0o755)
    source_root = Path(__file__).resolve().parents[1] / "src"
    monkeypatch.setenv("PYTHONPATH", str(source_root))
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    installer.install_staged(stage, stable)

    completed = subprocess.run(
        [str(stable), "--version"],
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )
    assert completed.returncode == 0
    assert completed.stdout.strip() == f"cross-agent-chat {__version__}"
    assert stage.exists()


def test_staged_install_setup_failure_restores_public_entrypoint_and_pointer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor-entrypoint")
    stable.chmod(0o751)
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)

    def fail_setup(*, prepared: object) -> InstallReport:
        assert prepared is not None
        raise SettingsError("setup failed")

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "setup", fail_setup)

    with pytest.raises(
        SettingsError, match="transition failed but rollback succeeded: setup failed"
    ):
        installer.install_staged(stage, stable)

    assert stable.read_text() == "predecessor-entrypoint"
    assert stat.S_IMODE(stable.stat().st_mode) == 0o751
    assert os.readlink(installer.current_runtime) == "releases/release-previous"
    assert not [
        item
        for item in installer.releases.iterdir()
        if item.name.startswith("release-") and item != previous
    ]


def test_staged_install_rolls_back_under_in_home_symlinked_data_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    storage = home / "storage"
    (home / ".local").mkdir(parents=True)
    storage.mkdir()
    (home / ".local/share").symlink_to(storage, target_is_directory=True)
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir()
    stable.write_text("predecessor")
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)

    def fail_setup(*, prepared: object) -> InstallReport:
        assert prepared is not None
        raise SettingsError("setup failed")

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "setup", fail_setup)

    with pytest.raises(SettingsError, match="transition failed but rollback succeeded"):
        installer.install_staged(stage, stable)

    assert stable.read_text() == "predecessor"
    assert not stage.exists()
    assert not list(installer.transactions.iterdir())


def test_staged_install_activation_failure_restores_custom_symlink_and_broker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    predecessor = home / "custom-runtime" / "bin" / "cross-agent-chat"
    predecessor.parent.mkdir(parents=True)
    predecessor.write_text("predecessor")
    stable.parent.mkdir(parents=True)
    stable.symlink_to("../custom-runtime/bin/cross-agent-chat")
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1
        if activations == 1:
            raise SettingsError("candidate activation failed")
        assert stable.resolve() == predecessor

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(
        SettingsError,
        match="transition failed but rollback succeeded: candidate activation failed",
    ):
        installer.install_staged(stage, stable)

    assert activations == 2
    assert os.readlink(stable) == "../custom-runtime/bin/cross-agent-chat"
    assert os.readlink(installer.current_runtime) == "releases/release-previous"
    assert predecessor.read_text() == "predecessor"


def test_staged_install_restores_independent_surfaces_when_rollback_bootout_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor-entrypoint")
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    original_settings = settings.read_bytes()
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(
        installer,
        "activate",
        lambda: (_ for _ in ()).throw(SettingsError("candidate activation failed")),
    )
    monkeypatch.setattr(
        installer,
        "_bootout",
        lambda: (_ for _ in ()).throw(SettingsError("candidate bootout failed")),
    )

    with pytest.raises(SettingsError, match="transition and rollback failed") as captured:
        installer.install_staged(stage, stable)

    assert "candidate bootout failed" in str(captured.value)
    assert stable.read_text() == "predecessor-entrypoint"
    assert os.readlink(installer.current_runtime) == "releases/release-previous"
    assert settings.read_bytes() == original_settings
    assert any(installer.transactions.iterdir())


def test_staged_install_fails_closed_on_unknown_current_pointer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local" / "bin" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    installer.current_runtime.write_text("unexpected")
    stopped = False

    def stop() -> None:
        nonlocal stopped
        stopped = True

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "_stop_couriers", stop)

    with pytest.raises(SettingsError, match="predecessor state is unknown"):
        installer.install_staged(stage, stable)

    assert not stopped
    assert installer.current_runtime.read_text() == "unexpected"


def test_staged_install_fails_before_mutation_for_unmanaged_orphan_broker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local/bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    stopped = False

    def stop() -> None:
        nonlocal stopped
        stopped = True

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: False)
    monkeypatch.setattr(installer, "_stop_couriers", stop)

    with pytest.raises(SettingsError, match="unmanaged; no changes were made"):
        installer.install_staged(stage, stable)

    assert not stopped
    assert stage.exists()
    assert not stable.exists()
    assert not installer.transactions.exists()


def test_staged_install_rejects_stable_parent_symlink_outside_home(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside"
    outside.mkdir()
    linked_parent = home / "linked-bin"
    linked_parent.parent.mkdir(parents=True)
    linked_parent.symlink_to(outside, target_is_directory=True)
    installer = Installer(home=home, executable=linked_parent / "cross-agent-chat", device="studio")

    with pytest.raises(SettingsError, match="owner-local"):
        installer._validate_stable_entrypoint(linked_parent / "cross-agent-chat")


def test_durable_parent_rejects_escape_before_creating_external_child(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside"
    home.mkdir()
    outside.mkdir()
    (home / ".config").symlink_to(outside, target_is_directory=True)
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )

    with pytest.raises(SettingsError, match="escapes home"):
        installer._ensure_durable_parent(home / ".config/cross-agent-chat")

    assert not (outside / "cross-agent-chat").exists()


def test_durable_parent_creates_private_managed_directories(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    parents = (
        home / ".claude",
        home / ".codex",
        home / ".config/cross-agent-chat",
        home / ".local/bin",
        home / "Library/LaunchAgents",
    )

    for parent in parents:
        installer._ensure_durable_parent(parent)

    for parent in parents:
        assert stat.S_IMODE(parent.stat().st_mode) == 0o700


def test_staged_install_canonicalizes_entrypoint_under_symlinked_home(tmp_path: Path) -> None:
    physical_home = tmp_path / "physical-home"
    physical_home.mkdir()
    linked_home = tmp_path / "linked-home"
    linked_home.symlink_to(physical_home, target_is_directory=True)
    installer = Installer(
        home=linked_home,
        executable=linked_home / ".local/bin/cross-agent-chat",
        device="studio",
    )

    stable = installer._validate_stable_entrypoint(linked_home / ".local/bin/cross-agent-chat")

    assert stable == physical_home / ".local/bin/cross-agent-chat"


@pytest.mark.parametrize("relative", ["current/bin", "releases/release-old/bin"])
def test_staged_install_rejects_runtime_internal_stable_entrypoint(
    tmp_path: Path, relative: str
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    internal = installer.runtime_root / relative / "cross-agent-chat"

    with pytest.raises(SettingsError, match="owner-local"):
        installer._validate_stable_entrypoint(internal)


def test_staged_install_rejects_symlinked_product_runtime_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside-runtime"
    outside.mkdir()
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.runtime_root.parent.mkdir(parents=True)
    installer.runtime_root.symlink_to(outside, target_is_directory=True)
    stage = outside / "releases" / "release-test"
    stage.mkdir(parents=True)

    with pytest.raises(SettingsError, match="runtime ownership is invalid"):
        installer._validate_staged_runtime(stage)


def test_staged_install_fails_closed_on_unfinished_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local" / "bin" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    unfinished = installer.transactions / "retained"
    unfinished.mkdir(parents=True)
    (unfinished / "metadata.json").write_text("{}")
    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())

    with pytest.raises(SettingsError, match="transaction metadata is invalid"):
        installer.install_staged(stage, stable)

    assert stage.exists()
    assert not stable.exists()


def test_recovery_discards_pre_mutation_preparing_directory(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    preparing = installer.transactions / ".preparing-interrupted"
    preparing.mkdir(parents=True)
    (preparing / "partial").write_text("incomplete")

    installer._recover_unfinished_transaction()

    assert not preparing.exists()
    assert not list(installer.transactions.iterdir())


def test_recovery_wraps_missing_backup_root_as_settings_error(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    candidate = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="config_written",
        staged=candidate,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(candidate),
    )
    _bind_transaction_marker(candidate, transaction)
    shutil.rmtree(installer.cache / "backups")

    with pytest.raises(SettingsError, match="transaction metadata is invalid"):
        installer._recover_unfinished_transaction()

    assert transaction.exists()
    assert candidate.exists()


def test_prepared_recovery_self_discards_after_backup_cache_cleanup(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    candidate = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=candidate,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(candidate),
    )
    _bind_transaction_marker(candidate, transaction)
    shutil.rmtree(installer.cache / "backups")

    installer._recover_unfinished_transaction()

    assert not transaction.exists()
    assert not candidate.exists()


def test_recovery_discards_non_transaction_file_residue(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.transactions.mkdir(parents=True)
    (installer.transactions / ".DS_Store").write_text("residue")

    installer._recover_unfinished_transaction()

    assert not list(installer.transactions.iterdir())


def test_recovery_names_ambiguous_transaction_directory(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    ambiguous = installer.transactions / "unknown-directory"
    ambiguous.mkdir(parents=True)

    with pytest.raises(SettingsError, match=re.escape(str(ambiguous))):
        installer._recover_unfinished_transaction()


def test_prepared_recovery_preserves_newer_runtime_and_entrypoint_state(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor")
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    transaction.chmod(0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)
    newer = installer.releases / "release-newer"
    (newer / "bin").mkdir(parents=True)
    (newer / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.unlink()
    installer.current_runtime.symlink_to("releases/release-newer")
    stable.write_text("newer-entrypoint")

    installer._recover_unfinished_transaction()

    assert os.readlink(installer.current_runtime) == "releases/release-newer"
    assert stable.read_text() == "newer-entrypoint"
    assert not stage.exists()
    assert not transaction.exists()


def test_prepared_recovery_accepts_absent_entrypoint_parent(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / ".local/bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)

    installer._recover_unfinished_transaction()

    assert not stable.parent.exists()
    assert not stage.exists()
    assert not transaction.exists()


def test_prepared_recovery_drops_journal_before_candidate_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)
    original_remove = installer._remove_release
    monkeypatch.setattr(
        installer,
        "_remove_release",
        lambda _candidate: (_ for _ in ()).throw(OSError("interrupted cleanup")),
    )

    with pytest.raises(OSError, match="interrupted cleanup"):
        installer._recover_unfinished_transaction()

    assert not transaction.exists()
    assert stage.exists()
    monkeypatch.setattr(installer, "_remove_release", original_remove)
    installer._prune_abandoned_staged_releases()
    assert not stage.exists()


def test_recovery_rejects_transaction_that_names_active_committed_release(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    installer = Installer(home=home, executable=stable, device="studio")
    active = installer.releases / "release-active"
    (active / "bin").mkdir(parents=True)
    (active / "bin/cross-agent-chat").write_text("active")
    (active / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-active")
    stable.symlink_to(installer.current_runtime / "bin/cross-agent-chat")
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=active,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(active),
    )

    with pytest.raises(SettingsError, match="transaction metadata is invalid"):
        installer._recover_unfinished_transaction()

    assert active.exists()
    assert installer.current_runtime.resolve() == active.resolve()
    assert stable.resolve() == active / "bin/cross-agent-chat"


def test_recovery_rejects_runtime_internal_stable_entrypoint(tmp_path: Path) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)
    metadata_path = transaction / "metadata.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["stable_entrypoint"] = str(
        (installer.runtime_root / "current/bin/cross-agent-chat").relative_to(home)
    )
    metadata_path.write_text(json.dumps(metadata))

    with pytest.raises(SettingsError, match="owner-local"):
        installer._recover_unfinished_transaction()

    assert stage.exists()


def test_runtime_switching_recovery_restores_pointer_and_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor")
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    installer._record_transaction(
        transaction,
        phase="runtime_switching",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)
    installer.current_runtime.unlink()
    installer.current_runtime.symlink_to("releases/release-test")
    stable.unlink()
    stable.symlink_to(installer.current_runtime / "bin/cross-agent-chat")
    monkeypatch.setattr(installer, "_bootout", lambda: None)

    installer._recover_unfinished_transaction()

    assert os.readlink(installer.current_runtime) == "releases/release-previous"
    assert stable.read_text() == "predecessor"
    assert not stage.exists()


def test_committing_recovery_conservatively_rolls_back_committed_marker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    installer.setup(prepared=prepared)
    config_expected = installer._setup_candidates(prepared)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    digest = _package_tree_digest(stage)
    installer._record_transaction(
        transaction,
        phase="committing",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=digest,
        config_expected=config_expected,
    )
    installer.current_runtime.symlink_to("releases/release-test")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(installer.current_runtime / "bin/cross-agent-chat")
    (stage / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    installer._recover_unfinished_transaction()

    assert not installer.current_runtime.exists()
    assert not stable.exists()
    assert not stage.exists()
    assert not transaction.exists()


def test_recovery_stops_service_effect_after_service_starting_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor")
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    installer.setup(prepared=prepared)
    config_expected = installer._setup_candidates(prepared)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    transaction.chmod(0o700)
    installer._record_transaction(
        transaction,
        phase="service_starting",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
        config_expected=config_expected,
    )
    _bind_transaction_marker(stage, transaction)
    bootouts = 0

    def bootout() -> None:
        nonlocal bootouts
        bootouts += 1

    monkeypatch.setattr(installer, "_bootout", bootout)
    monkeypatch.setattr(installer, "_wait_for_broker_port_release", lambda: True)

    installer._recover_unfinished_transaction()

    assert bootouts == 1
    assert stable.read_text() == "predecessor"
    assert not stage.exists()


def test_remove_release_rejects_symlink_to_predecessor(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    predecessor = installer.releases / "release-predecessor"
    predecessor.mkdir(parents=True)
    (predecessor / ".cross-agent-chat-release").write_text(
        "cross-agent-chat-runtime-v1:committed\n"
    )
    candidate = installer.releases / "release-candidate"
    candidate.symlink_to(predecessor, target_is_directory=True)

    with pytest.raises(SettingsError, match="unowned runtime"):
        installer._remove_release(candidate)

    assert predecessor.exists()
    assert candidate.is_symlink()


def test_recovery_rejects_symlinked_transaction_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    outside = tmp_path / "outside"
    victim = outside / ".preparing-victim"
    victim.mkdir(parents=True)
    (victim / "keep").write_text("unrelated")
    installer.transactions.parent.mkdir(parents=True)
    installer.transactions.symlink_to(outside, target_is_directory=True)

    with pytest.raises(SettingsError, match="runtime ownership is invalid"):
        installer._recover_unfinished_transaction()

    assert (victim / "keep").read_text() == "unrelated"


def test_recovery_rejects_symlinked_transaction_entry(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    outside = tmp_path / "outside-transaction"
    outside.mkdir()
    installer.transactions.mkdir(parents=True)
    (installer.transactions / "transaction").symlink_to(outside, target_is_directory=True)

    with pytest.raises(SettingsError, match="transaction state is ambiguous"):
        installer._recover_unfinished_transaction()

    assert outside.exists()


def test_recovery_rejects_stable_entrypoint_parent_escape(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor")
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    prepared = installer._prepare_setup()
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    transaction.chmod(0o700)
    installer._record_transaction(
        transaction,
        phase="prepared",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=_package_tree_digest(stage),
    )
    _bind_transaction_marker(stage, transaction)
    metadata_path = transaction / "metadata.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["stable_entrypoint"] = "../outside/cross-agent-chat"
    metadata_path.write_text(json.dumps(metadata))
    outside = tmp_path / "outside/cross-agent-chat"
    outside.parent.mkdir()
    outside.write_text("unrelated")

    with pytest.raises(SettingsError, match="transaction metadata is invalid"):
        installer._recover_unfinished_transaction()

    assert outside.read_text() == "unrelated"


def test_interrupted_transaction_restores_pointer_entrypoint_and_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor-entrypoint")
    installer = Installer(home=home, executable=stable, device="studio")
    previous = installer.releases / "release-previous"
    (previous / "bin").mkdir(parents=True)
    (previous / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-previous")
    stage = _staged_runtime(installer)
    current_snapshot = _snapshot_path(installer.current_runtime)
    entrypoint_snapshot = _snapshot_path(stable)
    prepared = installer._prepare_setup()
    digest = _package_tree_digest(stage)
    installer.setup(prepared=prepared)
    config_expected = installer._setup_candidates(prepared)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True, mode=0o700)
    transaction.chmod(0o700)
    installer._record_transaction(
        transaction,
        phase="config_written",
        staged=stage,
        stable_entrypoint=stable,
        current_snapshot=current_snapshot,
        entrypoint_snapshot=entrypoint_snapshot,
        config_backup=prepared.backup,
        previous_broker_loaded=False,
        previous_broker_healthy=False,
        package_tree_sha256=digest,
        config_expected=config_expected,
    )
    _bind_transaction_marker(stage, transaction)
    installer.current_runtime.unlink()
    installer.current_runtime.symlink_to("releases/release-test")
    stable.unlink()
    stable.symlink_to(installer.current_runtime / "bin" / "cross-agent-chat")
    assert str(stable) in installer.claude_config.read_text()
    monkeypatch.setattr(installer, "_bootout", lambda: None)

    installer._recover_unfinished_transaction()

    assert os.readlink(installer.current_runtime) == "releases/release-previous"
    assert stable.read_text() == "predecessor-entrypoint"
    assert not installer.claude_config.exists()
    assert not stage.exists()
    assert not transaction.exists()


def test_setup_retains_backup_and_reports_compound_rollback_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"theme": "light"}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    prepared = installer._prepare_setup()
    writes = 0

    def fail_write(path: Path, payload: bytes, mode: int = 0o600) -> None:
        nonlocal writes
        writes += 1
        if writes == 1:
            path.write_bytes(payload)
            return
        if writes == 2:
            raise OSError("candidate config write failed")
        raise OSError("provider rollback write failed")

    monkeypatch.setattr("cross_agent_chat.install._atomic_write", fail_write)

    with pytest.raises(SetupRollbackError) as captured:
        installer.setup(prepared=prepared)

    assert "candidate config write failed" in str(captured.value)
    assert "provider rollback write failed" in str(captured.value)
    assert captured.value.backup == prepared.backup
    assert prepared.backup.exists()


def test_staged_install_health_rollback_keeps_live_courier_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    predecessor = installer.releases / "release-original" / "bin" / "cross-agent-chat"
    predecessor.parent.mkdir(parents=True)
    predecessor.write_text("original live courier executable")
    (predecessor.parents[1] / ".cross-agent-chat-release").write_text(
        "cross-agent-chat-runtime-v1:committed\n"
    )
    installer.current_runtime.symlink_to("releases/release-original")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(predecessor)
    stage = _staged_runtime(installer)
    cwd = tmp_path / "live-session"
    cwd.mkdir()
    route = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device="studio",
        cwd=str(cwd),
        pid=os.getpid(),
    )
    Registry(installer.state).upsert(route)
    courier = CodexCourier(alias=route.alias, generation=route.generation)
    event_id = str(uuid4())
    courier.accept(event_id, "accepted before failed upgrade")
    route_bytes = (installer.state / "routes.json").read_bytes()
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(
        installer,
        "_stop_couriers",
        lambda: pytest.fail("staged installation must not stop a live courier"),
    )
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: False)
    monkeypatch.setattr(installer, "_wait_for_broker_health", lambda _check: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError, match="background broker did not become healthy"):
        installer.install_staged(stage, stable)

    assert activations == 2
    assert installer.current_runtime.resolve() == predecessor.parents[1]
    assert stable.resolve() == predecessor
    assert predecessor.read_text() == "original live courier executable"
    assert (installer.state / "routes.json").read_bytes() == route_bytes
    assert Registry(installer.state).routes() == [route]
    assert courier.pending_ids() == [event_id]
    assert not stage.exists()


def test_staged_install_does_not_restore_config_before_config_phase(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat import install as install_module

    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    stable.parent.mkdir(parents=True)
    stable.write_text("predecessor")
    settings = home / ".claude/settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"generation": "preflight"}))
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)

    def fail_runtime_switch(_target: str, _destination: Path) -> None:
        settings.write_text(json.dumps({"generation": "newer"}))
        raise SettingsError("runtime transition failed")

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(install_module, "_atomic_symlink", fail_runtime_switch)
    monkeypatch.setattr(
        installer,
        "_stop_couriers",
        lambda: pytest.fail("staged installation must not stop a live courier"),
    )

    with pytest.raises(SettingsError, match="runtime transition failed"):
        installer.install_staged(stage, stable)

    assert json.loads(settings.read_text()) == {"generation": "newer"}


def test_staged_install_health_failure_restores_predecessor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    predecessor = home / "legacy-root" / "bin" / "cross-agent-chat"
    predecessor.parent.mkdir(parents=True)
    predecessor.write_text("predecessor")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(predecessor)
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    with pytest.raises(SettingsError, match="background broker did not become healthy"):
        installer.install_staged(stage, stable)

    assert activations == 2
    assert stable.resolve() == predecessor
    assert predecessor.read_text() == "predecessor"


def test_rollback_restores_loaded_unhealthy_predecessor_without_health_promotion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    candidate = _staged_runtime(installer)
    transaction = installer.transactions / "retained"
    transaction.mkdir(parents=True)
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(
        installer,
        "_wait_for_previous_broker_health",
        lambda: pytest.fail("previously unhealthy broker was promoted to a health requirement"),
    )

    installer._rollback_transition(
        transaction_path=transaction,
        config_backup=home / "unused-backup",
        current_snapshot=_snapshot_path(installer.current_runtime),
        entrypoint_snapshot=_snapshot_path(stable),
        candidate=candidate,
        runtime_transition_started=False,
        config_transition_started=False,
        service_transition_started=True,
        previous_broker_loaded=True,
        previous_broker_healthy=False,
    )

    assert activations == 1
    assert not candidate.exists()
    assert not transaction.exists()


def test_rollback_rejects_unloaded_previously_loaded_unhealthy_predecessor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    candidate = _staged_runtime(installer)
    transaction = installer.transactions / "retained"
    transaction.mkdir(parents=True)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)

    with pytest.raises(SettingsError, match="previous broker did not become loaded"):
        installer._rollback_transition(
            transaction_path=transaction,
            config_backup=home / "unused-backup",
            current_snapshot=_snapshot_path(installer.current_runtime),
            entrypoint_snapshot=_snapshot_path(home / "bin/cross-agent-chat"),
            candidate=candidate,
            runtime_transition_started=False,
            config_transition_started=False,
            service_transition_started=True,
            previous_broker_loaded=True,
            previous_broker_healthy=False,
        )

    assert candidate.exists()
    assert transaction.exists()


def test_rollback_durably_drops_journal_before_candidate_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    candidate = _staged_runtime(installer)
    transaction = installer.transactions / ("a" * 32)
    transaction.mkdir(parents=True)
    _bind_transaction_marker(candidate, transaction)
    original_remove = installer._remove_release
    monkeypatch.setattr(
        installer,
        "_remove_release",
        lambda _candidate: (_ for _ in ()).throw(OSError("interrupted cleanup")),
    )

    with pytest.raises(OSError, match="interrupted cleanup"):
        installer._rollback_transition(
            transaction_path=transaction,
            config_backup=home / "unused-backup",
            current_snapshot=_snapshot_path(installer.current_runtime),
            entrypoint_snapshot=_snapshot_path(home / "bin/cross-agent-chat"),
            candidate=candidate,
            runtime_transition_started=False,
            config_transition_started=False,
            service_transition_started=False,
            previous_broker_loaded=False,
            previous_broker_healthy=False,
        )

    assert not transaction.exists()
    assert candidate.exists()
    monkeypatch.setattr(installer, "_remove_release", original_remove)
    installer._prune_abandoned_staged_releases()
    assert not candidate.exists()


def test_staged_install_retains_evidence_when_predecessor_restart_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    predecessor = home / "legacy-root" / "bin" / "cross-agent-chat"
    predecessor.parent.mkdir(parents=True)
    predecessor.write_text("predecessor")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(predecessor)
    installer = Installer(home=home, executable=stable, device="studio")
    stage = _staged_runtime(installer)
    activations = 0

    def activate() -> None:
        nonlocal activations
        activations += 1
        if activations == 1:
            raise SettingsError("candidate activation failed")
        raise SettingsError("predecessor restart failed")

    monkeypatch.setattr(installer, "_validate_staged_runtime", lambda _: stage.resolve())
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_wait_for_previous_broker_health", lambda: True)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", activate)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    with pytest.raises(SettingsError, match="transition and rollback failed") as captured:
        installer.install_staged(stage, stable)

    assert "candidate activation failed" in str(captured.value)
    assert "predecessor restart failed" in str(captured.value)
    assert stable.resolve() == predecessor
    assert any(installer.transactions.iterdir())
    retained = [item for item in installer.releases.iterdir() if item.name.startswith("release-")]
    assert len(retained) == 1


def test_loaded_predecessor_health_snapshot_retries_transient_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    health_checks = 0

    def health(*, deadline: float) -> bool:
        del deadline
        nonlocal health_checks
        health_checks += 1
        return health_checks > 1

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: True)
    monkeypatch.setattr(installer, "_previous_broker_is_healthy", health)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    installer.install()

    assert health_checks == 2


def test_install_allows_bounded_launchd_throttle_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    checks = 0

    def verify(**_kwargs: float) -> bool:
        nonlocal checks
        checks += 1
        return checks > 21

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", verify)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    installer.install()

    assert checks == 22


def test_install_allows_broker_readiness_after_sixty_seconds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    checks = 0

    def verify(**_kwargs: float) -> bool:
        nonlocal checks
        checks += 1
        return checks == 241

    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)
    monkeypatch.setattr(installer, "activate", lambda: None)
    monkeypatch.setattr(installer, "verify", verify)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", lambda _: None)

    installer.install()

    assert checks == 241


def test_upgrade_install_preserves_live_couriers_and_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    calls: list[str] = []
    report = InstallReport(changed_paths=(), backup=tmp_path / "backup")
    monkeypatch.setattr(installer, "setup", lambda **_: report)
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: pytest.fail("couriers stopped"))
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: pytest.fail("routes removed"))
    monkeypatch.setattr(installer, "activate", lambda: calls.append("activate"))
    monkeypatch.setattr(installer, "verify", lambda **_kwargs: True)

    assert installer.install() == report
    assert calls == ["activate"]


def test_uninstall_removes_only_owned_background_surfaces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    calls: list[list[str]] = []
    stopped = False

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal stopped
        calls.append(command)
        if command[:2] == ["launchctl", "bootout"]:
            stopped = True
        if command[:2] == ["launchctl", "print"] and stopped:
            return subprocess.CompletedProcess(command, 113, "", "not found")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)

    installer.uninstall()

    claude = json.loads((home / ".claude.json").read_text())
    assert "cross-agent-chat" not in claude.get("mcpServers", {})
    assert not installer.launch_agent.exists()
    assert [
        "launchctl",
        "bootout",
        f"gui/{__import__('os').getuid()}/io.github.kwonsyup.cross-agent-chat",
    ] in calls


def test_uninstall_preserves_shared_claude_cross_session_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"crossSessionInbound": "accept"}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()

    assert json.loads(settings.read_text())["crossSessionInbound"] == "accept"


def test_uninstall_preserves_in_home_provider_configuration_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    shared = home / "shared-config"
    shared.mkdir(parents=True)
    provider_paths = (
        installer.claude_settings,
        installer.claude_config,
        installer.codex_config,
        installer.codex_hooks,
        installer.launch_agent,
    )
    targets: dict[Path, Path] = {}
    for index, path in enumerate(provider_paths):
        target = shared / f"provider-{index}"
        target.write_text("" if path == installer.codex_config else "{}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(target)
        targets[path] = target
    installer.setup()
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)
    monkeypatch.setattr(installer, "_remove_runtime_state", lambda: None)

    installer.uninstall()

    assert all(path.is_symlink() for path in provider_paths)
    assert not targets[installer.launch_agent].exists()
    assert json.loads(targets[installer.claude_config].read_text()).get("mcpServers", {}) == {}
    hooks = json.loads(targets[installer.codex_hooks].read_text()).get("hooks", {})
    assert all(not _owned_hook(group) for groups in hooks.values() for group in groups)

    installer.setup()

    assert all(path.is_symlink() for path in provider_paths)
    assert all(target.exists() for target in targets.values())


def test_uninstall_restores_absent_claude_cross_session_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()

    assert "crossSessionInbound" not in json.loads(installer.claude_settings.read_text())


def test_uninstall_restores_prior_claude_cross_session_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    settings = home / ".claude" / "settings.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"crossSessionInbound": "prompt"}))
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()

    assert json.loads(settings.read_text())["crossSessionInbound"] == "prompt"


def test_verify_requires_loaded_responsive_background_broker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    runtime = home / "runtime"
    executable = runtime / "bin" / "cross-agent-chat"
    module = runtime / "lib" / "cross_agent_chat" / "tailnet_broker.py"
    executable.parent.mkdir(parents=True)
    executable.write_text("candidate")
    module.parent.mkdir(parents=True)
    module.write_text("candidate")
    installer = Installer(home=home, executable=executable, device="studio")
    installer.setup()

    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(command, 113, "", "not found"),
    )
    assert not installer.verify()

    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(
            command,
            0,
            f"state = running\nprogram = {executable}\npid = 4242\n",
            "",
        ),
    )
    monkeypatch.setattr(
        "cross_agent_chat.runtime.request_tailnet",
        lambda *_args, **_kwargs: {
            "schema_version": 1,
            "status": "READY",
            "pid": 4242,
            "version": __version__,
            "module_path": str(module),
        },
    )
    assert installer.verify()


def test_broker_health_rejects_spawn_scheduled_job_with_orphan_ready_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable = home / "runtime" / "bin" / "cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text("candidate")
    installer = Installer(home=home, executable=executable, device="studio")
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda command, **_: subprocess.CompletedProcess(
            command,
            0,
            f"state = spawn scheduled\nprogram = {executable}\nlast exit code = 2\n",
            "",
        ),
    )
    requested = False

    def ready(*_args: object, **_kwargs: object) -> dict[str, object]:
        nonlocal requested
        requested = True
        return {"schema_version": 1, "status": "READY"}

    monkeypatch.setattr("cross_agent_chat.runtime.request_tailnet", ready)

    assert not installer.broker_is_healthy()
    assert not requested


def test_previous_broker_health_accepts_legacy_response_only_from_launchd_pid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local" / "bin" / "cross-agent-chat"
    legacy = home / "legacy-runtime" / "bin" / "cross-agent-chat"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("legacy")
    installer = Installer(home=home, executable=stable, device="studio")

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        return subprocess.CompletedProcess(
            command,
            0,
            f"state = running\nprogram = {legacy}\npid = 4242\n",
            "",
        )

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(
        "cross_agent_chat.runtime.request_tailnet",
        lambda *_args, **_kwargs: {"schema_version": 1, "status": "READY"},
    )

    assert not installer.broker_is_healthy()
    assert installer._previous_broker_is_healthy()


def test_previous_broker_health_accepts_same_program_legacy_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executable = tmp_path / "legacy-runtime" / "bin" / "cross-agent-chat"
    executable.parent.mkdir(parents=True)
    executable.write_text("legacy")
    installer = Installer(home=tmp_path / "home", executable=executable, device="studio")

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        return subprocess.CompletedProcess(
            command,
            0,
            f"state = running\nprogram = {executable}\npid = 4242\n",
            "",
        )

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(
        "cross_agent_chat.runtime.request_tailnet",
        lambda *_args, **_kwargs: {"schema_version": 1, "status": "READY"},
    )

    assert installer._previous_broker_is_healthy()


def test_previous_broker_health_binds_rich_version_to_predecessor_program(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = tmp_path / "previous-runtime"
    executable = runtime / "bin/cross-agent-chat"
    module = runtime / "lib/cross_agent_chat/tailnet_broker.py"
    executable.parent.mkdir(parents=True)
    executable.write_text("previous")
    module.parent.mkdir(parents=True)
    module.write_text("previous")
    installer = Installer(home=tmp_path / "home", executable=executable, device="studio")
    response_version = "0.1.1"

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if command[0] == "/usr/sbin/lsof":
            return subprocess.CompletedProcess(command, 0, "4242\n", "")
        if command == [str(executable), "--version"]:
            return subprocess.CompletedProcess(command, 0, "cross-agent-chat 0.1.1\n", "")
        return subprocess.CompletedProcess(
            command,
            0,
            f"state = running\nprogram = {executable}\npid = 4242\n",
            "",
        )

    def request(*_args: object, **_kwargs: object) -> dict[str, object]:
        return {
            "schema_version": 1,
            "status": "READY",
            "pid": 4242,
            "version": response_version,
            "module_path": str(module),
        }

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr("cross_agent_chat.runtime.request_tailnet", request)

    assert installer._previous_broker_is_healthy()
    response_version = "0.1.0"
    assert not installer._previous_broker_is_healthy()


def test_broker_health_reports_timeout_as_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    monkeypatch.setattr(
        "cross_agent_chat.install.subprocess.run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            subprocess.TimeoutExpired(["launchctl"], 5)
        ),
    )

    assert not installer.broker_is_healthy()


def test_broker_health_uses_bounded_ten_second_local_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable = home / "runtime/bin/cross-agent-chat"
    module = home / "runtime/lib/cross_agent_chat/tailnet_broker.py"
    executable.parent.mkdir(parents=True)
    executable.write_text("candidate")
    module.parent.mkdir(parents=True)
    module.write_text("candidate")
    installer = Installer(home=home, executable=executable, device="studio")
    timeouts: list[float] = []
    monkeypatch.setattr(
        installer,
        "_broker_service",
        lambda **_kwargs: BrokerService(pid=4242, program=executable),
    )

    def request(*_args: object, **kwargs: object) -> dict[str, object]:
        timeout = kwargs.get("timeout")
        assert isinstance(timeout, float)
        timeouts.append(timeout)
        return {
            "schema_version": 1,
            "status": "READY",
            "pid": 4242,
            "version": __version__,
            "module_path": str(module),
        }

    monkeypatch.setattr("cross_agent_chat.runtime.request_tailnet", request)

    assert installer.broker_is_healthy()
    assert len(timeouts) == 1
    assert 9.0 < timeouts[0] <= BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS
    monkeypatch.setattr(
        "cross_agent_chat.runtime.request_tailnet",
        lambda *_args, **_kwargs: {
            "schema_version": 1,
            "status": "READY",
            "pid": 4242,
            "version": "9.9.9",
            "module_path": str(module),
        },
    )
    assert not installer.broker_is_healthy()


def test_candidate_health_wait_has_one_monotonic_total_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    installer = Installer(
        home=tmp_path / "home", executable=Path("/opt/cross-agent-chat"), device="studio"
    )
    now = 0.0
    timeouts: list[float] = []

    def monotonic() -> float:
        return now

    def sleep(duration: float) -> None:
        nonlocal now
        now += duration

    def unavailable(timeout: float) -> bool:
        nonlocal now
        timeouts.append(timeout)
        now += timeout
        return False

    monkeypatch.setattr("cross_agent_chat.install.time.monotonic", monotonic)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", sleep)

    assert not installer._wait_for_broker_health(unavailable)
    assert now == pytest.approx(BROKER_HEALTH_WAIT_SECONDS)
    assert timeouts
    assert all(0 < timeout <= BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS for timeout in timeouts)


def test_predecessor_health_wait_uses_one_request_per_iteration_and_total_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executable = tmp_path / "legacy/bin/cross-agent-chat"
    installer = Installer(home=tmp_path / "home", executable=executable, device="studio")
    now = 0.0
    timeouts: list[float] = []
    sleeps: list[float] = []

    def monotonic() -> float:
        return now

    def sleep(duration: float) -> None:
        nonlocal now
        sleeps.append(duration)
        now += duration

    def request(*_args: object, **kwargs: object) -> dict[str, object]:
        nonlocal now
        timeout = kwargs.get("timeout")
        assert isinstance(timeout, float)
        timeouts.append(timeout)
        now += timeout
        return {"schema_version": 1, "status": "UNAVAILABLE"}

    monkeypatch.setattr("cross_agent_chat.install.time.monotonic", monotonic)
    monkeypatch.setattr("cross_agent_chat.install.time.sleep", sleep)
    monkeypatch.setattr(
        installer,
        "_broker_service",
        lambda **_kwargs: BrokerService(pid=4242, program=tmp_path / "previous/bin/chat"),
    )
    monkeypatch.setattr(installer, "_local_broker_listener_pid", lambda **_kwargs: 4242)
    monkeypatch.setattr("cross_agent_chat.runtime.request_tailnet", request)

    assert not installer._wait_for_previous_broker_health()
    assert now == pytest.approx(BROKER_HEALTH_WAIT_SECONDS)
    assert len(timeouts) == len(sleeps) + 1
    assert all(0 < timeout <= BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS for timeout in timeouts)


def test_uninstall_removes_owned_runtime_state_and_backups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    installer.state.mkdir(parents=True, mode=0o700)
    installer.state.chmod(0o700)
    (installer.state / "marker").write_text("owned")

    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    assert not installer.uninstall()

    assert not installer.state.exists()
    assert not installer.cache.exists()
    assert not installer.install_state.exists()


def test_uninstall_preserves_durable_intents_without_resolving_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(home=home, executable=Path("/opt/cross-agent-chat"), device="studio")
    installer.setup()
    original = _seed_durable_intents(installer)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)

    assert installer.uninstall()

    assert (installer.state / "intents.json").read_bytes() == original
    assert (installer.state / ".intents.lock").exists()
    statuses = {item["status"] for item in json.loads(original)}
    assert statuses == {"PRE_EFFECT_REJECTED", "UNKNOWN_DELIVERY", "TRANSPORT_ACCEPTED"}
    assert not installer.launch_agent.exists()


def test_uninstall_and_reinstall_preserve_foreign_entries_and_durable_intents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    executable = Path("/opt/cross-agent-chat")
    installer = Installer(home=home, executable=executable, device="studio", devin_global=True)
    assert installer.devin_hooks is not None

    def canonical(value: object) -> bytes:
        return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()

    foreign_claude_hook = {
        "matcher": "",
        "hooks": [{"type": "command", "command": "foreign-claude-session-start"}],
    }
    foreign_claude_server = {"type": "stdio", "command": "foreign-claude-mcp"}
    foreign_codex_group = {
        "matcher": "",
        "hooks": [{"type": "command", "command": "foreign-codex-hook"}],
    }
    foreign_codex_server = {"command": "foreign-codex-mcp", "args": ["--flag"]}
    foreign_devin_hook = {
        "matcher": "",
        "hooks": [{"type": "command", "command": "foreign-devin-hook"}],
    }
    foreign_devin_server = {"type": "stdio", "command": "foreign-devin-mcp"}
    hooks_path = installer.codex_hooks
    foreign_trust_key = f"{hooks_path}:session_start:0:0"
    foreign_trust = {"trusted_hash": "sha256:" + "f" * 64}
    owned_trust = {
        f"{hooks_path}:session_start:1:0": {
            "trusted_hash": _hook_trust_hash(
                _hook_command(executable, "codex", "studio", "SessionStart"),
                "SessionStart",
                _hook_timeout("codex", "SessionStart"),
            )
        },
        f"{hooks_path}:session_end:0:0": {
            "trusted_hash": _hook_trust_hash(
                _hook_command(executable, "codex", "studio", "SessionEnd"),
                "SessionEnd",
                3,
            )
        },
        f"{hooks_path}:stop:0:0": {
            "trusted_hash": _hook_trust_hash(
                _hook_command(executable, "codex", "studio", "Stop"),
                "Stop",
                3,
            )
        },
    }
    installer.claude_settings.parent.mkdir(parents=True)
    installer.claude_settings.write_text(
        json.dumps({"hooks": {"SessionStart": [foreign_claude_hook]}})
    )
    installer.claude_config.parent.mkdir(parents=True, exist_ok=True)
    installer.claude_config.write_text(
        json.dumps({"mcpServers": {"foreign-claude-mcp": foreign_claude_server}})
    )
    installer.codex_hooks.parent.mkdir(parents=True, exist_ok=True)
    installer.codex_hooks.write_text(json.dumps({"hooks": {"SessionStart": [foreign_codex_group]}}))
    trust_rows = {foreign_trust_key: foreign_trust, **owned_trust}
    installer.codex_config.write_text(
        "[mcp_servers.foreign-codex-mcp]\n"
        'command = "foreign-codex-mcp"\n'
        'args = ["--flag"]\n\n'
        "[hooks.state]\n"
        + "\n".join(
            f"{json.dumps(key)} = {{ trusted_hash = {json.dumps(row['trusted_hash'])} }}"
            for key, row in trust_rows.items()
        )
        + "\n"
    )
    installer.devin_hooks.parent.mkdir(parents=True, exist_ok=True)
    installer.devin_hooks.write_text(json.dumps({"hooks": {"SessionStart": [foreign_devin_hook]}}))
    installer.devin_mcp.parent.mkdir(parents=True, exist_ok=True)
    installer.devin_mcp.write_text(
        json.dumps({"mcpServers": {"foreign-devin-mcp": foreign_devin_server}})
    )

    installer.setup()
    first_plist = installer.launch_agent.read_bytes()
    assert tomllib.loads(installer.codex_config.read_text())["hooks"]["state"] == trust_rows

    installer.state.mkdir(parents=True, mode=0o700)
    installer.state.chmod(0o700)
    intent_rows = [
        {
            "schema_version": 1,
            "event_id": f"00000000-0000-4000-8000-00000000000{index}",
            "source_key": f"{index:064x}",
            "source_generation": "00000000-0000-4000-8000-000000000010",
            "source_alias": "claude@studio:source:00000000",
            "target_key": f"{index + 16:064x}",
            "target_generation": "00000000-0000-4000-8000-000000000011",
            "payload_digest": f"{index + 32:064x}",
            "status": status,
            "timestamp": f"2026-09-04T00:00:0{index}+00:00",
        }
        for index, status in enumerate(
            (
                "PENDING",
                "REMOTE_AUTHORIZED",
                "TRANSPORT_ACCEPTED",
                "UNKNOWN_DELIVERY",
                "PRE_EFFECT_REJECTED",
            )
        )
    ]
    intents_payload = json.dumps(intent_rows, indent=2).encode() + b"\n"
    intents = installer.state / "intents.json"
    intents.write_bytes(intents_payload)
    intents.chmod(0o600)
    lock_payload = b"fixture-lock-identity\n"
    lock = installer.state / ".intents.lock"
    lock.write_bytes(lock_payload)
    lock.chmod(0o600)
    lock_stat = lock.stat()
    lock_identity = (lock_stat.st_dev, lock_stat.st_ino)

    monkeypatch.setattr(Installer, "_stop_broker", lambda self: None)
    monkeypatch.setattr(cli, "discover_executable", lambda _: executable)
    monkeypatch.setattr(cli, "known_tailnet_address", lambda: None)

    cli.run(parser().parse_args(["uninstall", "--device", "studio"]))
    assert (
        "Delivery intent records remain available for owner inspection." in capsys.readouterr().out
    )

    settings = json.loads(installer.claude_settings.read_text())
    assert canonical(settings) == canonical({"hooks": {"SessionStart": [foreign_claude_hook]}})
    claude = json.loads(installer.claude_config.read_text())
    assert canonical(claude["mcpServers"]["foreign-claude-mcp"]) == canonical(foreign_claude_server)
    assert set(claude["mcpServers"]) == {"foreign-claude-mcp"}
    codex_hooks = json.loads(installer.codex_hooks.read_text())
    assert canonical(codex_hooks) == canonical({"hooks": {"SessionStart": [foreign_codex_group]}})
    codex_text = installer.codex_config.read_text()
    assert OWNED_TOML_START not in codex_text
    parsed_codex = tomllib.loads(codex_text)
    assert canonical(parsed_codex["mcp_servers"]["foreign-codex-mcp"]) == canonical(
        foreign_codex_server
    )
    assert set(parsed_codex["mcp_servers"]) == {"foreign-codex-mcp"}
    assert parsed_codex["hooks"]["state"] == {foreign_trust_key: foreign_trust}
    assert "hooks" not in parsed_codex.get("features", {})
    devin_hooks = json.loads(installer.devin_hooks.read_text())
    assert canonical(devin_hooks) == canonical({"hooks": {"SessionStart": [foreign_devin_hook]}})
    devin_mcp = json.loads(installer.devin_mcp.read_text())
    assert canonical(devin_mcp["mcpServers"]["foreign-devin-mcp"]) == canonical(
        foreign_devin_server
    )
    assert set(devin_mcp["mcpServers"]) == {"foreign-devin-mcp"}
    assert (installer.state / "intents.json").read_bytes() == intents_payload
    assert lock.read_bytes() == lock_payload
    lock_stat = lock.stat()
    assert (lock_stat.st_dev, lock_stat.st_ino) == lock_identity
    assert not installer.launch_agent.exists()
    assert not installer.install_state.exists()
    assert not installer.verify_configuration()

    monkeypatch.setattr(Installer, "broker_is_healthy", lambda self, **_kwargs: True)
    assert cli.run(parser().parse_args(["doctor", "--device", "studio", "--json"])) == 1
    doctor = json.loads(capsys.readouterr().out)
    assert doctor["integration"] == "needs setup"
    assert doctor["local_broker"] == "healthy"

    installer.setup()
    fresh = Installer(
        home=tmp_path / "fresh-home",
        executable=executable,
        device="studio",
        devin_global=True,
    )
    fresh.setup()

    assert installer.launch_agent.read_bytes() == first_plist
    actual_agent = plistlib.loads(installer.launch_agent.read_bytes())
    fresh_agent = plistlib.loads(fresh.launch_agent.read_bytes())
    # The same installed configuration uses each home-specific CLI front door.
    fresh_path = fresh_agent["EnvironmentVariables"]["PATH"]
    fresh_agent["EnvironmentVariables"]["PATH"] = fresh_path.replace(
        str(fresh.home) + "/", str(installer.home) + "/", 1
    )
    assert actual_agent == fresh_agent
    assert (installer.state / "intents.json").read_bytes() == intents_payload
    assert lock.read_bytes() == lock_payload
    lock_stat = lock.stat()
    assert (lock_stat.st_dev, lock_stat.st_ino) == lock_identity
    settings = json.loads(installer.claude_settings.read_text())
    assert settings["crossSessionInbound"] == "accept"
    assert canonical(settings["hooks"]["SessionStart"][0]) == canonical(foreign_claude_hook)
    assert len(settings["hooks"]["SessionStart"]) == 2
    claude = json.loads(installer.claude_config.read_text())
    assert canonical(claude["mcpServers"]["foreign-claude-mcp"]) == canonical(foreign_claude_server)
    assert "cross-agent-chat" in claude["mcpServers"]
    codex_hooks = json.loads(installer.codex_hooks.read_text())
    assert canonical(codex_hooks["hooks"]["SessionStart"][0]) == canonical(foreign_codex_group)
    assert len(codex_hooks["hooks"]["SessionStart"]) == 2
    parsed_codex = tomllib.loads(installer.codex_config.read_text())
    assert canonical(parsed_codex["mcp_servers"]["foreign-codex-mcp"]) == canonical(
        foreign_codex_server
    )
    assert "cross-agent-chat" in parsed_codex["mcp_servers"]
    # Setup only retains provider-written trust; the provider writes it again.
    assert parsed_codex["hooks"]["state"] == {foreign_trust_key: foreign_trust}
    devin_hooks = json.loads(installer.devin_hooks.read_text())
    assert canonical(devin_hooks["hooks"]["SessionStart"][0]) == canonical(foreign_devin_hook)
    assert len(devin_hooks["hooks"]["SessionStart"]) == 2
    devin_mcp = json.loads(installer.devin_mcp.read_text())
    assert canonical(devin_mcp["mcpServers"]["foreign-devin-mcp"]) == canonical(
        foreign_devin_server
    )
    assert "cross-agent-chat" in devin_mcp["mcpServers"]
    assert installer.install_state.exists()
    assert installer.verify_configuration()
    assert cli.run(parser().parse_args(["doctor", "--device", "studio", "--json"])) == 0
    doctor = json.loads(capsys.readouterr().out)
    assert doctor["integration"] == "healthy"
    assert doctor["local_broker"] == "healthy"


def test_uninstall_recovery_failure_precedes_all_configuration_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.setup()
    before = {path: path.read_bytes() for path in installer.config_paths if path.exists()}
    monkeypatch.setattr(
        installer,
        "_recover_unfinished_transaction",
        lambda: (_ for _ in ()).throw(SettingsError("recovery failed")),
    )

    with pytest.raises(SettingsError, match="recovery failed"):
        installer.uninstall()

    assert {path: path.read_bytes() for path in before} == before


def test_uninstall_rejects_malformed_runtime_before_configuration_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.setup()
    installer.current_runtime.parent.mkdir(parents=True, exist_ok=True)
    installer.current_runtime.write_text("malformed")
    before = {path: path.read_bytes() for path in installer.config_paths if path.exists()}
    monkeypatch.setattr(
        installer,
        "_stop_broker",
        lambda: pytest.fail("uninstall effect ran before runtime ownership preflight"),
    )

    with pytest.raises(SettingsError, match="installed runtime ownership is invalid"):
        installer.uninstall()

    assert {path: path.read_bytes() for path in before} == before


def test_uninstall_resumes_committed_release_cleanup_without_current_pointer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    installer.setup()
    release = installer.releases / "release-residue"
    (release / "bin").mkdir(parents=True)
    (release / "bin/cross-agent-chat").write_text("owned")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.executable.parent.mkdir(parents=True, exist_ok=True)
    installer.executable.symlink_to(release / "bin/cross-agent-chat")
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    monkeypatch.setattr(installer, "_stop_couriers", lambda: None)

    installer.uninstall()

    assert not release.exists()
    assert not installer.executable.exists()
    assert not installer.executable.is_symlink()
    assert not installer.install_state.exists()


def test_runtime_removal_preflight_prunes_abandoned_staging(tmp_path: Path) -> None:
    home = tmp_path / "home"
    installer = Installer(
        home=home, executable=home / ".local/bin/cross-agent-chat", device="studio"
    )
    staging = installer.releases / "release-abandoned"
    staging.mkdir(parents=True)
    (staging / ".cross-agent-chat-release").write_text(
        "cross-agent-chat-runtime-v1:staged:999999:" + "0" * 64 + "\n"
    )

    assert installer._prepare_runtime_removal(None) is None
    assert not staging.exists()


def test_uninstall_through_release_binary_removes_persisted_public_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / ".local/bin/cross-agent-chat"
    release = home / ".local/share/cross-agent-chat-runtime/releases/release-current"
    candidate = release / "bin/cross-agent-chat"
    candidate.parent.mkdir(parents=True)
    candidate.write_text("candidate")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    current = home / ".local/share/cross-agent-chat-runtime/current"
    current.symlink_to("releases/release-current")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(current / "bin/cross-agent-chat")
    Installer(home=home, executable=stable, device="studio").setup()
    direct = Installer(home=home, executable=candidate, device="studio")
    monkeypatch.setattr(direct, "_stop_broker", lambda: None)
    monkeypatch.setattr(direct, "_stop_couriers", lambda: None)

    direct.uninstall()

    assert not stable.exists()
    assert not current.exists()
    assert not release.exists()


def test_uninstall_ignores_unrelated_broken_default_symlink_after_preflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-bin/cross-agent-chat"
    release = home / ".local/share/cross-agent-chat-runtime/releases/release-current"
    candidate = release / "bin/cross-agent-chat"
    candidate.parent.mkdir(parents=True)
    candidate.write_text("candidate")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    current = home / ".local/share/cross-agent-chat-runtime/current"
    current.symlink_to("releases/release-current")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(current / "bin/cross-agent-chat")
    installed = Installer(home=home, executable=stable, device="studio")
    installed.setup()
    default = home / ".local/bin/cross-agent-chat"
    default.parent.mkdir(parents=True)
    default.symlink_to(home / "missing-unrelated")
    monkeypatch.setattr(installed, "_stop_broker", lambda: None)
    monkeypatch.setattr(installed, "_stop_couriers", lambda: None)

    installed.uninstall()

    assert default.is_symlink()
    assert not default.exists()
    assert not stable.exists()
    assert not current.exists()
    assert not release.exists()


def test_runtime_removal_revalidates_entrypoint_before_unlink(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    stable = home / "custom-bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    release = installer.releases / "release-current"
    candidate = release / "bin/cross-agent-chat"
    candidate.parent.mkdir(parents=True)
    candidate.write_text("candidate")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-current")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(installer.current_runtime / "bin/cross-agent-chat")
    plan = installer._prepare_runtime_removal(stable)
    assert plan is not None
    replacement = home / "replacement"
    replacement.write_text("unrelated")
    stable.unlink()
    stable.symlink_to(replacement)

    with pytest.raises(SettingsError, match="ownership changed"):
        installer._remove_installed_runtime(plan)

    assert stable.is_symlink()
    assert stable.resolve() == replacement
    assert replacement.read_text() == "unrelated"
    assert installer.current_runtime.resolve() == release.resolve()
    assert release.exists()


def test_uninstall_removes_stable_runtime_but_not_legacy_predecessor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "configured-bin" / "cross-agent-chat"
    legacy = home / "configured-tool-root" / "bin" / "cross-agent-chat"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("legacy")
    installer = Installer(home=home, executable=stable, device="studio")
    release = installer.releases / "release-current"
    candidate = release / "bin" / "cross-agent-chat"
    candidate.parent.mkdir(parents=True)
    candidate.write_text("candidate")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    unrelated = installer.releases / "release-unrelated"
    unrelated.mkdir()
    (unrelated / "keep").write_text("unrelated")
    staging = installer.releases / "release-in-progress"
    staging.mkdir()
    identity = _process_identity_digest(os.getpid())
    assert identity is not None
    (staging / ".cross-agent-chat-release").write_text(
        f"cross-agent-chat-runtime-v1:staged:{os.getpid()}:{identity}\n"
    )
    abandoned = installer.releases / "release-abandoned"
    abandoned.mkdir()
    (abandoned / ".cross-agent-chat-release").write_text(
        "cross-agent-chat-runtime-v1:staged:999999999:" + "0" * 64 + "\n"
    )
    reused = installer.releases / "release-reused-pid"
    reused.mkdir()
    (reused / ".cross-agent-chat-release").write_text(
        f"cross-agent-chat-runtime-v1:staged:{os.getpid()}:" + "0" * 64 + "\n"
    )
    installer.current_runtime.symlink_to("releases/release-current")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(installer.current_runtime / "bin" / "cross-agent-chat")
    installer.setup()
    stopped = False

    def run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        nonlocal stopped
        if command[:2] == ["launchctl", "bootout"]:
            stopped = True
        if command[:2] == ["launchctl", "print"] and stopped:
            return subprocess.CompletedProcess(command, 113, "", "not found")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("cross_agent_chat.install.subprocess.run", run)
    monkeypatch.setattr(installer, "_broker_port_is_available", lambda: True)
    monkeypatch.setattr(
        "cross_agent_chat.install._process_identity_digest",
        lambda pid: identity if pid == os.getpid() else None,
    )

    installer.uninstall()

    assert not stable.exists()
    assert not installer.current_runtime.exists()
    assert not release.exists()
    assert (unrelated / "keep").read_text() == "unrelated"
    assert (staging / ".cross-agent-chat-release").read_text() == (
        f"cross-agent-chat-runtime-v1:staged:{os.getpid()}:{identity}\n"
    )
    assert not abandoned.exists()
    assert not reused.exists()
    assert legacy.read_text() == "legacy"


def test_uninstall_retains_runtime_when_broker_port_cannot_be_released(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    stable = home / "bin/cross-agent-chat"
    installer = Installer(home=home, executable=stable, device="studio")
    release = installer.releases / "release-current"
    candidate = release / "bin/cross-agent-chat"
    candidate.parent.mkdir(parents=True)
    candidate.write_text("candidate")
    (release / ".cross-agent-chat-release").write_text("cross-agent-chat-runtime-v1:committed\n")
    installer.current_runtime.symlink_to("releases/release-current")
    stable.parent.mkdir(parents=True)
    stable.symlink_to(installer.current_runtime / "bin/cross-agent-chat")
    installer.setup()
    monkeypatch.setattr(
        installer,
        "_stop_broker",
        lambda: (_ for _ in ()).throw(SettingsError("broker port remained occupied")),
    )

    with pytest.raises(SettingsError, match="broker port remained occupied"):
        installer.uninstall()

    assert stable.is_symlink()
    assert installer.current_runtime.is_symlink()
    assert release.exists()


def test_discover_executable_preserves_stable_symlink_identity(tmp_path: Path) -> None:
    runtime = tmp_path / "runtime" / "bin" / "cross-agent-chat"
    runtime.parent.mkdir(parents=True)
    runtime.write_text("candidate")
    stable = tmp_path / "bin" / "cross-agent-chat"
    stable.parent.mkdir()
    stable.symlink_to(runtime)

    assert discover_executable(stable) == stable.absolute()


def test_install_lock_serializes_concurrent_transactions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    first = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    second = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")
    active = 0
    maximum_active = 0
    guard = threading.Lock()

    def transaction(_stage: Path, _stable: Path) -> InstallReport:
        nonlocal active, maximum_active
        with guard:
            active += 1
            maximum_active = max(maximum_active, active)
        time.sleep(0.05)
        with guard:
            active -= 1
        return InstallReport(changed_paths=(), backup=tmp_path / "backup")

    monkeypatch.setattr(first, "_install_staged", transaction)
    monkeypatch.setattr(second, "_install_staged", transaction)
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(
            workers.map(
                lambda installer: installer.install_staged(
                    tmp_path / "stage", home / "bin/cross-agent-chat"
                ),
                (first, second),
            )
        )

    assert len(results) == 2
    assert maximum_active == 1


def test_install_lock_rejects_symlinked_share_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    outside = tmp_path / "outside"
    outside.mkdir()
    (home / ".local").mkdir(parents=True)
    (home / ".local" / "share").symlink_to(outside, target_is_directory=True)
    installer = Installer(home=home, executable=home / "bin/cross-agent-chat", device="studio")

    with (
        pytest.raises(SettingsError, match="lock ownership is invalid"),
        installer._exclusive_lock(),
    ):
        pytest.fail("unsafe lock acquired")

    assert not list(outside.iterdir())
