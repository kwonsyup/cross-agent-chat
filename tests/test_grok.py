"""Grok CLI: setup leaves its other settings alone, and each message arrives once."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from cross_agent_chat import cli, couriers, grok, hook_io, ownership, sending, wire
from cross_agent_chat.codex import CodexCourier
from cross_agent_chat.config_files import SettingsError
from cross_agent_chat.core import Inbox, Registry, Route, session_key
from cross_agent_chat.install import Installer
from cross_agent_chat.install_state import installed_device, resolve_providers
from cross_agent_chat.recipient import local_token
from cross_agent_chat.roster import PEERS_REQUEST, _targets_from_tailnet
from cross_agent_chat.tailnet_broker import handle_broker_request

CONFIG = """# my settings
[cli]
theme = "dark"  # keep

[mcp_servers.example]
command = "example"
"""


def _installer(home: Path) -> Installer:
    return Installer(
        home=home,
        executable=home / ".local/bin/cross-agent-chat",
        device="studio",
        providers=resolve_providers(home=home),
    )


@pytest.mark.parametrize("before", [CONFIG, "", None])
def test_setup_and_uninstall_give_back_the_same_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, before: str | None
) -> None:
    monkeypatch.setattr(Installer, "_stop_broker", lambda *_a, **_k: None)
    home = tmp_path / "test home"
    (home / ".grok/hooks").mkdir(parents=True)
    config, hooks = home / ".grok/config.toml", home / ".grok/hooks/cross-agent-chat.json"
    other = home / ".grok/hooks/other.json"
    other.write_text("{}")
    if before is not None:
        config.write_text(before)
    installer = _installer(home)
    assert installer.providers == ("grok",)

    installer.setup()
    installer.setup()

    assert installer.verify_configuration()
    assert (
        installed_device(home=home, codex_home=None, claude_config_dir=None, providers=("grok",))
        == "studio"
    )
    assert (before or "") in config.read_text()
    groups = json.loads(hooks.read_bytes())["hooks"]
    for event, operation in grok.HOOK_OPERATIONS.items():
        ((handler,),) = [group["hooks"] for group in groups[event]]
        assert f"_grok-{operation} --device studio" in handler["command"]

    installer.uninstall()

    assert config.read_text() == (before or "")
    assert json.loads(hooks.read_bytes()) == {}
    assert other.read_text() == "{}"


def test_connecting_turns_the_server_on_and_an_update_leaves_it_off(tmp_path: Path) -> None:
    (tmp_path / ".grok").mkdir()
    config = tmp_path / ".grok/config.toml"
    config.write_text('disabled_mcp_servers = ["other", "cross-agent-chat"]\n')
    installer = _installer(tmp_path)

    installer.setup()
    assert 'disabled_mcp_servers = ["other"]' in config.read_text()

    config.write_text(config.read_text().replace('["other"]', '["other", "cross-agent-chat"]'))
    installer.setup()
    assert '["other", "cross-agent-chat"]' in config.read_text()


def test_other_settings_on_the_server_entry_are_kept(tmp_path: Path) -> None:
    (tmp_path / ".grok").mkdir()
    config = tmp_path / ".grok/config.toml"
    config.write_text(
        '[mcp_servers.cross-agent-chat]\ncommand = "old"\nargs = []\nstartup_timeout_sec = 9\n'
    )
    installer = _installer(tmp_path)
    installer.setup()
    assert "startup_timeout_sec = 9" in config.read_text() and installer.verify_configuration()


def test_a_provider_added_later_gets_its_own_settings_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Installer, "_stop_broker", lambda *_a, **_k: None)
    (tmp_path / ".grok").mkdir()
    _installer(tmp_path).setup()
    (tmp_path / ".claude").mkdir()
    settings = tmp_path / ".claude/settings.json"
    settings.write_text('{"crossSessionInbound": "ask"}')

    installer = Installer(
        home=tmp_path,
        executable=tmp_path / ".local/bin/cross-agent-chat",
        device="studio",
        providers=resolve_providers(home=tmp_path, requested=("claude",)),
    )
    installer.setup()
    installer.setup()
    assert json.loads(settings.read_text())["crossSessionInbound"] == "accept"
    installer.uninstall()
    assert json.loads(settings.read_text()) == {"crossSessionInbound": "ask"}


def test_a_broken_grok_config_is_never_overwritten(tmp_path: Path) -> None:
    (tmp_path / ".grok").mkdir()
    config = tmp_path / ".grok/config.toml"
    config.write_text("not = = toml")
    with pytest.raises(SettingsError, match=r"Grok config\.toml is invalid"):
        _installer(tmp_path).setup()
    assert config.read_text() == "not = = toml"


def test_a_session_receives_each_message_once_and_can_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root, sid, pid = tmp_path / "state", str(uuid4()), os.getpid()
    monkeypatch.setenv("CAC_ALIAS", "terminal")
    monkeypatch.setattr(ownership, "nearest_owner", lambda *_args: pid)
    monkeypatch.setattr(ownership, "recipient_owner_identity", lambda *_a: ("a" * 64, tmp_path))
    monkeypatch.setattr(ownership, "_owner_anchor_document", lambda *_args: None)
    monkeypatch.setattr(couriers, "_spawn_courier", lambda *_args: None)

    def emulate_socket(path: Path, frame: dict[str, Any], **_: object) -> dict[str, object]:
        if frame["operation"] == "shutdown":
            return {"schema_version": 1, "status": "STOPPING", "generation": frame["generation"]}
        route = next(r for r in Registry(root).routes() if wire.socket_path(root, r) == path)
        if frame["operation"] == "bootstrap":
            return {"schema_version": 1, "status": "BOOTSTRAPPED", "generation": route.generation}
        if frame["operation"] == "health":
            return couriers.courier_health(root, route, None)
        courier = CodexCourier(
            alias=route.alias,
            generation=route.generation,
            provider=route.provider,
            inbox=Inbox(root, route),
        )
        return couriers.courier_accept(route, courier, frame["event_id"], frame["message"])

    monkeypatch.setattr(wire, "request_socket", emulate_socket)

    def hook(event: str, session: str = sid, **fields: object) -> dict[str, Any]:
        payload = {
            "hook_event_name": event,
            "sessionId": session,
            "workspaceRoot": str(tmp_path),
            "cwd": str(tmp_path),
            **fields,
        }
        monkeypatch.setattr(hook_io, "_hook_json_record", lambda: json.dumps(payload))
        cli.main(
            [
                "_grok-" + grok.HOOK_OPERATIONS[event],
                *("--device", "device", "--pid", str(pid), "--state-root", str(root)),
            ]
        )
        return dict(json.loads(capsys.readouterr().out or "{}"))

    assert hook("SessionStart") == {}
    agent = ownership.authenticate_mcp_sender(root, "grok", pid, None)
    # Versions that predate Grok share these files with sessions still open.
    assert agent.logical_alias is None and not (root / "aliases/terminal.json").exists()
    assert "grok" not in (root / "routes.json").read_text()

    peer = Route.create(
        provider="codex", session_id=str(uuid4()), device="device", pid=pid, cwd=str(tmp_path)
    )
    Registry(root).upsert(peer)
    token = local_token(root, session_key("grok", sid), agent.generation)
    first = sending.send(root, peer, token, "first question")
    assert first["status"] == "TRANSPORT_ACCEPTED"

    assert hook("PostToolUse", session=str(uuid4())) == {}  # a subagent's tool
    assert hook("Stop", reason="shutdown") == {}  # nobody left to read it
    shown = hook("PostToolUse")["hookSpecificOutput"]["additionalContext"]
    assert shown.endswith("first question")
    assert hook("PostToolUse") == {} and hook("Stop", reason="end_turn") == {}

    sending.send(root, peer, token, "second question")
    stop = hook("Stop", reason="end_turn")
    assert stop["decision"] == "block" and stop["reason"].endswith("second question")
    assert hook("Stop", reason="end_turn", stopHookActive=True) == {}

    back = local_token(root, session_key(peer.provider, peer.session_id), peer.generation)
    answer = sending.send(root, agent, back, "answer")
    assert Inbox(root, peer).peek()[0]["event_id"] == answer["event_id"]

    # Other Macs: 0.7.1 must not see an unknown provider among the peers it checks.
    roster = handle_broker_request(root, dict(PEERS_REQUEST), "100.64.0.2")
    assert "grok" not in json.dumps(roster["peers"])
    seen, understood = _targets_from_tailnet("100.64.0.2", roster)
    assert understood and "grok" in {target.provider for target in seen}
    oldest = {"schema_version": 1, "operation": "peers"}
    assert "grok" not in json.dumps(handle_broker_request(root, oldest, "100.64.0.2"))

    hook("SessionEnd")
    assert [route.provider for route in Registry(root).routes()] == ["codex"]


@pytest.mark.parametrize(
    ("name", "expected"),
    [("grok", True), ("grok-1.0.116-macos-aarch64", True), ("grokking", False), ("zsh", False)],
)
def test_any_installed_version_is_recognised(name: str, expected: bool) -> None:
    """An update adds a file beside the running one, and hooks must still find it."""
    assert grok.is_grok(Path("/anywhere") / name) is expected
