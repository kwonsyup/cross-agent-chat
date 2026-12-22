from __future__ import annotations

import importlib.util
from importlib.machinery import ModuleSpec
from pathlib import Path

import pytest

from cross_agent_chat import cli
from cross_agent_chat.config_files import SettingsError
from cross_agent_chat.install import Installer


def test_bridge_flag_persists_only_after_successful_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".claude").mkdir()
    installer = Installer(
        home=tmp_path,
        executable=tmp_path / ".local/bin/cross-agent-chat",
        device="studio",
        providers=["claude"],
    )
    marker = installer.bridge_marker
    assert cli.parser().parse_args(["setup"]).iterm2_bridge is None
    installer.setup()
    assert not marker.exists()
    installer.iterm2_bridge = (
        cli.parser().parse_args(["setup", "--enable-iterm2-bridge"]).iterm2_bridge
    )
    original = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name: ModuleSpec("iterm2", None) if name == "iterm2" else original(name),
    )
    with pytest.raises(SettingsError, match="verification failed"):
        installer.setup(verify=lambda: False)
    assert not marker.exists()
    installer.setup()
    assert marker.read_bytes() == b"1\n"
    assert marker.stat().st_mode & 0o777 == 0o600
    installer.iterm2_bridge = None
    installer.setup()
    assert marker.read_bytes() == b"1\n"
    installer.iterm2_bridge = (
        cli.parser().parse_args(["setup", "--disable-iterm2-bridge"]).iterm2_bridge
    )
    installer.setup()
    assert marker.read_bytes() == b"0\n"
    assert installer.verify_configuration()
