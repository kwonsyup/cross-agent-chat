"""Antigravity lifecycle, exact sender identity and native ACP wake custody."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from cross_agent_chat import (
    agy,
    core,
    couriers,
    devin,
    devin_acp,
    hook_io,
    ownership,
    roster,
    sending,
    wire,
)
from cross_agent_chat.codex import CodexCourier
from cross_agent_chat.core import AliasInUse, ChatError, Inbox, Registry, Route, session_key
from cross_agent_chat.devin import ProcessFacts
from cross_agent_chat.recipient import local_token
from cross_agent_chat.tailnet_broker import handle_broker_request


def test_lazy_hook_registration_receive_and_send(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "state"
    sid = str(uuid4())
    pid = os.getpid()
    monkeypatch.setenv("CAC_ALIAS", "terminal")
    monkeypatch.setattr(agy, "owner_pid", lambda pid: pid)
    monkeypatch.setattr(ownership, "recipient_owner_identity", lambda *args: ("a" * 64, tmp_path))
    monkeypatch.setattr(ownership, "_owner_anchor_document", lambda *args: None)
    monkeypatch.setattr(couriers, "_spawn_courier", lambda *args: None)

    def emulate_socket(path: Path, frame: dict[str, Any], **_: object) -> dict[str, object]:
        route = next(r for r in Registry(root).routes() if wire.socket_path(root, r) == path)
        if frame["operation"] == "bootstrap":
            return {"schema_version": 1, "status": "BOOTSTRAPPED", "generation": route.generation}
        if frame["operation"] == "health":
            return couriers.courier_health(root, route, None)
        assert frame["operation"] == "accept"
        courier = CodexCourier(
            alias=route.logical_alias or route.alias,
            generation=route.generation,
            provider=route.provider,
            inbox=Inbox(root, route),
        )
        return couriers.courier_accept(route, courier, frame["event_id"], frame["message"])

    monkeypatch.setattr(wire, "request_socket", emulate_socket)

    def hook(operation: str, event: str, **fields: object) -> dict[str, Any]:
        payload = {
            "hookEventName": event,
            "conversationId": sid,
            "workspacePaths": [str(tmp_path)],
            **fields,
        }
        monkeypatch.setattr(hook_io, "_hook_json_record", lambda: json.dumps(payload))
        agy.hook(operation, "device", pid, str(root))
        return dict(json.loads(capsys.readouterr().out))

    # A resumed CLI may reach PostToolUse before its first SessionStart.
    assert hook("drain", "PostToolUse") == {}
    agent = ownership.authenticate_mcp_sender(root, "agy", pid, None)
    assert agent.logical_alias == "terminal" and agent.session_id == sid
    peer = Route.create(
        provider="codex", session_id=str(uuid4()), device="device", pid=pid, cwd=str(tmp_path)
    )
    Registry(root).upsert(peer)
    token = local_token(root, session_key("agy", sid), agent.generation)
    received = sending.send(root, peer, token, "first question")
    assert received["status"] == "TRANSPORT_ACCEPTED"
    assert hook("drain", "PostToolUse") == {}
    assert hook("stop", "Stop", fullyIdle=False) == {}
    assert hook("stop", "Stop", fullyIdle=True, continuationActive=True) == {}
    wake = hook(
        "stop", "Stop", fullyIdle=True, continuationActive=False, terminationReason="NO_TOOL_CALL"
    )
    assert wake == {"decision": "continue", "reason": "Check cross-agent-chat inbox"}
    body = hook("drain", "PreInvocation")["injectSteps"][0]["userMessage"]
    assert received["event_id"] in body and body.endswith("first question")
    assert hook("drain", "PreInvocation") == {}
    assert Registry(root).bound_alias("terminal") == agent
    token = local_token(root, session_key(peer.provider, peer.session_id), peer.generation)
    reply = sending.send(root, agent, token, "reply")
    assert Inbox(root, peer).peek()[0]["event_id"] == reply["event_id"]

    request = {"schema_version": 1, "operation": "peers"}
    legacy = handle_broker_request(root, request, "100.64.0.2")
    assert all(t.provider != "agy" for t in roster._targets_from_tailnet("100.64.0.2", legacy)[0])
    response = handle_broker_request(root, {**request, "include_agy": True}, "100.64.0.2")
    targets, _ = roster._targets_from_tailnet(
        "100.64.0.2",
        response,
    )
    assert any(t.provider == "agy" and t.generation == agent.generation for t in targets)


def test_acp_wake_leaves_body_for_restarting_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = Route.create(
        provider="agy", session_id=str(uuid4()), device="device", pid=os.getpid(), cwd=str(tmp_path)
    )
    Registry(tmp_path).upsert(route)
    event = str(uuid4())
    inbox = Inbox(tmp_path, route)
    inbox.put(event, "unread body")
    monkeypatch.setattr(devin, "acp_host_observed", lambda *_: True)
    health = couriers.courier_health(tmp_path, route, None)
    assert (
        health["delivery_mode"] == "agy_acp_hosted" and health["delivery_mechanism"] == "agy_hook"
    )
    adapter = devin_acp.CourierInbox(tmp_path, route.pid, "agy")
    assert adapter.take(str(uuid4()), lambda: True) is None
    assert adapter.take(route.session_id, lambda: False) is None
    assert adapter.take(route.session_id, lambda: True) == (event, "Check cross-agent-chat inbox")
    assert adapter.take(route.session_id, lambda: True) is None
    assert inbox.peek() == [{"event_id": event, "message": "unread body"}]
    assert not json.loads((tmp_path / "routes.json").read_text())


def test_cli_ancestry_and_ambiguous_engine_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    exe = tmp_path / "agy"
    pid = os.getpid()
    monkeypatch.setattr(agy, "binary", lambda: exe)
    monkeypatch.setattr(
        core, "process_facts", lambda child: ProcessFacts(pid if child == 700001 else 1, 1, 0)
    )
    monkeypatch.setattr(
        ownership, "_hook_invoker_binary", lambda child: exe if child == pid else tmp_path / "other"
    )
    assert agy.owner_pid(700001) == pid
    assert agy.owner_pid(700002) is None
    for _ in range(2):
        Registry(tmp_path).upsert(
            Route.create(
                provider="agy", session_id=str(uuid4()), device="device", pid=pid, cwd=str(tmp_path)
            )
        )
    with pytest.raises(ChatError, match="exact Agy sender is unavailable"):
        ownership.authenticate_mcp_sender(tmp_path, "agy", 700001, None)
    with pytest.raises(ChatError, match="exact Antigravity sender is unavailable"):
        ownership.authenticate_mcp_sender(tmp_path, "agy", 700002, None)


def test_late_lazy_hook_cannot_replace_new_account(tmp_path: Path) -> None:
    def route(pid: int) -> Route:
        return Route.create(
            provider="agy",
            session_id=str(uuid4()),
            device="device",
            pid=pid,
            cwd=str(tmp_path),
            alias="terminal",
        )

    registry = Registry(tmp_path)
    current = route(os.getpid())
    registry.upsert(current)
    with pytest.raises(AliasInUse):
        registry.upsert_or_reuse_live_owner(route(700001))
    assert registry.bound_alias("terminal") == current


def test_a_session_survives_antigravity_updating_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The update renames the program that is still running; its owner must stay the same."""
    installed = tmp_path / "agy"
    installed.write_bytes(b"new")
    renamed = tmp_path / "agy.1797924287829869000.old"
    renamed.write_bytes(b"running")

    class Library:
        path = installed

        def proc_pidpath(self, _pid: int, buffer: Any, _size: int) -> int:
            buffer.value = os.fsencode(self.path)
            return len(buffer.value)

    library = Library()
    monkeypatch.setattr("cross_agent_chat.ownership.ctypes.CDLL", lambda _name: library)
    before = ownership._hook_invoker_binary(1)
    library.path = renamed
    assert ownership._hook_invoker_binary(1) == before == installed.resolve()
    library.path = tmp_path / "agy.backup.old"
    library.path.write_bytes(b"other")
    assert ownership._hook_invoker_binary(1) == library.path.resolve()
