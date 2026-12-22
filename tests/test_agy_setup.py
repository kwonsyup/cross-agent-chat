"""Antigravity's named hook groups and eager MCP tools share normal install custody."""

from __future__ import annotations

import json
import shlex
from pathlib import Path

import pytest

from cross_agent_chat import cli
from cross_agent_chat.config_files import SettingsError
from cross_agent_chat.install import Installer
from cross_agent_chat.install_state import installed_device, resolve_providers


def _installer(home: Path) -> Installer:
    return Installer(
        home=home,
        executable=home / ".local/bin/cross-agent-chat",
        device="studio",
        providers=resolve_providers(home=home),
    )


def test_setup_doctor_and_uninstall_preserve_other_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "test home"
    (home / ".gemini/antigravity-cli").mkdir(parents=True)
    config = home / ".gemini/config"
    config.mkdir()
    mcp, hooks = config / "mcp_config.json", config / "hooks.json"
    other_server = {"command": "example", "args": []}
    other_group = {"enabled": False, "PreInvocation": [{"command": "true"}]}
    hooks.write_text(json.dumps({"example": other_group}))
    mcp.write_text(json.dumps({"mcpServers": {"example": other_server}, "extra": True}))
    installer = _installer(home)
    assert installer.providers == ("agy",)
    installer.setup()
    installer.setup()
    assert installer.verify_configuration()
    assert (
        installed_device(home=home, codex_home=None, claude_config_dir=None, providers=("agy",))
        == "studio"
    )
    group = json.loads(hooks.read_bytes())["cross-agent-chat"]
    assert set(group) == {"SessionStart", "PreInvocation", "PostToolUse", "Stop"}
    for event, action in (
        ("SessionStart", "register"),
        ("PreInvocation", "drain"),
        ("PostToolUse", "drain"),
        ("Stop", "stop"),
    ):
        (handler,) = group[event]
        if event == "PostToolUse":
            assert handler["matcher"] == "*"
            (handler,) = handler["hooks"]
        arguments = shlex.split(handler["command"])
        assert arguments == [
            str(installer.executable),
            "_agy-" + action,
            "--device",
            "studio",
            "--pid",
            "$PPID",
        ]
        assert cli.parser().parse_args([*arguments[1:-1], "22"]).pid == 22
    servers = json.loads(mcp.read_bytes())
    expected = servers["mcpServers"]["cross-agent-chat"]
    assert "eager" not in expected and expected["command"] == str(installer.executable)
    tools = {name: {"eager": True} for name in ("chat_peers", "chat_send", "chat_status")}
    assert expected["tools"] == tools
    assert cli.parser().parse_args(expected["args"]).provider == "agy"
    expected["tools"]["chat_send"]["eager"] = False
    mcp.write_text(json.dumps(servers))
    assert not installer.verify_configuration()
    # Upgrade a previously managed entry from server-level to per-tool eager settings.
    del expected["tools"]
    expected["eager"] = True
    mcp.write_text(json.dumps(servers))
    assert not installer.verify_configuration()
    installer.setup()
    migrated = json.loads(mcp.read_bytes())["mcpServers"]["cross-agent-chat"]
    assert "eager" not in migrated and migrated["tools"] == tools
    assert installer.verify_configuration()
    monkeypatch.setattr(installer, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(installer, "_stop_broker", lambda: None)
    installer.uninstall()
    assert json.loads(hooks.read_bytes()) == {"example": other_group}
    assert json.loads(mcp.read_bytes()) == {"extra": True, "mcpServers": {"example": other_server}}


def test_failed_verification_restores_agy_files(tmp_path: Path) -> None:
    home = tmp_path / "home"
    (home / ".gemini/antigravity-cli").mkdir(parents=True)
    installer = _installer(home)
    installer.agy_hooks.parent.mkdir(exist_ok=True)
    original = b'{  "example" : {} }'
    installer.agy_hooks.write_bytes(original)
    with pytest.raises(SettingsError, match="verification"):
        installer.setup(verify=lambda: False)
    assert installer.agy_hooks.read_bytes() == original
    assert not installer.agy_mcp.exists()
    assert not installer.install_state.exists()


def test_legacy_config_survives_provider_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    legacy = home / ".gemini/antigravity-cli"
    shared = home / ".gemini/config"
    legacy.mkdir(parents=True)
    shared.mkdir()
    original = {
        "hooks.json": {"example": {}},
        "mcp_config.json": {"mcpServers": {"example": {"command": "echo"}}},
    }
    for name, doc in original.items():
        (legacy / name).write_text(json.dumps(doc))
    before = _installer(home)
    before.setup()
    assert before.agy_hooks.parent == legacy
    assert not (shared / "hooks.json").exists()
    before.setup()
    for name in original:
        (legacy / name).rename(shared / name)
        (legacy / name).symlink_to(shared / name)
    after = _installer(home)
    assert after.verify_configuration() and after.agy_mcp.parent == shared
    monkeypatch.setattr(after, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(after, "_stop_broker", lambda: None)
    after.uninstall()
    for name, doc in original.items():
        assert (legacy / name).is_symlink() and json.loads((shared / name).read_text()) == doc


@pytest.mark.parametrize("filename", ["hooks.json", "mcp_config.json"])
def test_config_migration_conflict_leaves_both_files_untouched(
    tmp_path: Path, filename: str
) -> None:
    legacy = tmp_path / ".gemini/antigravity-cli" / filename
    shared = tmp_path / ".gemini/config" / filename
    legacy.parent.mkdir(parents=True)
    shared.parent.mkdir()
    legacy.write_bytes(b'{"first":{}}')
    shared.write_bytes(b'{"second":{}}')
    with pytest.raises(SettingsError, match="would overwrite"):
        _installer(tmp_path).setup()
    assert legacy.read_bytes() == b'{"first":{}}' and shared.read_bytes() == b'{"second":{}}'


def test_uninstall_from_another_entrypoint_removes_the_agy_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    (home / ".gemini/antigravity-cli").mkdir(parents=True)
    installer = _installer(home)
    installer.setup()
    other = Installer(
        home=home,
        executable=home / ".local/share/cross-agent-chat-runtime/current/bin/cross-agent-chat",
        device="studio",
        providers=("agy",),
    )
    monkeypatch.setattr(other, "broker_is_loaded", lambda: False)
    monkeypatch.setattr(other, "_stop_broker", lambda: None)

    other.uninstall()

    assert "cross-agent-chat" not in json.loads(installer.agy_hooks.read_bytes())


def test_setup_treats_an_empty_provider_config_file_as_empty(tmp_path: Path) -> None:
    home = tmp_path / "home"
    (home / ".gemini/antigravity-cli").mkdir(parents=True)
    config = home / ".gemini/config"
    config.mkdir()
    (config / "mcp_config.json").write_text("")
    (config / "hooks.json").write_text("\n")
    installer = _installer(home)

    installer.setup()

    assert "cross-agent-chat" in json.loads((config / "mcp_config.json").read_text())["mcpServers"]
    assert installer.verify_configuration()
