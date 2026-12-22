from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from uuid import uuid4

import pytest

from cross_agent_chat import (
    claude_runtime,
    couriers,
    hook_io,
    receiving,
    roster,
    sending,
    tailnet,
    tracking,
    wire,
)
from cross_agent_chat.claude_runtime import ClaudeSendMessageRefused
from cross_agent_chat.core import (
    ChatError,
    Inbox,
    Registry,
    Route,
    UnknownDeliveryError,
    session_key,
)
from cross_agent_chat.transport import remote_envelope


def _remote_delivery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    accept_response: (
        dict[str, object] | BaseException | Callable[[Route, dict[str, object]], dict[str, object]]
    ),
) -> dict[str, object]:
    target = Route.create(
        provider="claude",
        session_id=str(uuid4()),
        device="target",
        cwd=str(tmp_path),
        pid=os.getpid(),
    )
    Registry(tmp_path).upsert(target)
    runtime_target = roster.Target(
        alias=target.alias,
        provider=target.provider,
        device=target.device,
        project=target.project,
        generation=target.generation,
        session_key=session_key(target.provider, target.session_id),
        remote=False,
        session_id=target.session_id,
        cwd=target.cwd,
        pid=target.pid,
    )
    event_id = str(uuid4())
    source_alias = "codex@source:project:sender"
    source_generation = str(uuid4())
    envelope = remote_envelope(
        event_id=event_id,
        source_alias=source_alias,
        source_generation=source_generation,
        target_alias=target.alias,
        generation=target.generation,
        message="controlled message",
    )

    def authorize(
        _address: str, payload: dict[str, object], **_kwargs: object
    ) -> dict[str, object]:
        return {
            **{key: value for key, value in payload.items() if key != "operation"},
            "status": "AUTHORIZED",
        }

    def socket(_path: Path, payload: dict[str, object], **_kwargs: object) -> dict[str, object]:
        if payload["operation"] == "health":
            return {
                "schema_version": 1,
                "status": "READY",
                "alias": target.alias,
                "generation": target.generation,
            }
        if isinstance(accept_response, BaseException):
            raise accept_response
        if callable(accept_response):
            return accept_response(target, payload)
        return accept_response

    monkeypatch.setattr(wire, "request_tailnet", authorize)
    monkeypatch.setattr(wire, "request_socket", socket)
    monkeypatch.setattr(
        roster, "_local_discovery", lambda *_args, **_kwargs: ([runtime_target], True)
    )
    return receiving.receive_remote(tmp_path, envelope, "100.64.0.11")


def test_provider_refusal_keeps_safe_reason_through_remote_consumer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def provider_refuses(_target: Route, payload: dict[str, object]) -> dict[str, object]:
        route = Registry(tmp_path).routes()[0]
        monkeypatch.setattr(claude_runtime, "exact_agent", lambda *_args: {"name": "fixture"})
        monkeypatch.setattr(claude_runtime, "discover_target_ref", lambda _name: "fixture-ref")
        monkeypatch.setattr(claude_runtime, "claude_alias", lambda *_args: route.alias)
        monkeypatch.setattr(wire, "executable", lambda: "fixture-claude")

        def refused(*_args: object) -> None:
            raise ClaudeSendMessageRefused("provider detail contains private text")

        monkeypatch.setattr(claude_runtime, "sendmessage", refused)
        return couriers.courier_accept(
            route,
            None,
            str(payload["event_id"]),
            str(payload["message"]),
        )

    response = _remote_delivery(tmp_path, monkeypatch, provider_refuses)

    assert isinstance(response["event_id"], str) and response["event_id"]
    assert {key: value for key, value in response.items() if key != "event_id"} == {
        "schema_version": 1,
        "status": "PRE_EFFECT_REJECTED",
        "provider": "claude",
        "error": "Claude SendMessage was refused before delivery",
    }
    assert "private" not in str(response)


def test_remote_consumer_preserves_unknown_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(UnknownDeliveryError):
        _remote_delivery(
            tmp_path,
            monkeypatch,
            UnknownDeliveryError("receipt missing after possible provider effect"),
        )


@pytest.mark.parametrize(
    "reason",
    [
        "fixture-secret arbitrary provider payload",
        "reply token is invalid",
        "reply token does not match the authenticated sender",
    ],
)
def test_remote_consumer_suppresses_unrecognized_secret_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    response = _remote_delivery(
        tmp_path,
        monkeypatch,
        lambda _target, payload: {
            "schema_version": 1,
            "event_id": payload["event_id"],
            "status": "PRE_EFFECT_REJECTED",
            "provider": "claude",
            "error": reason,
        },
    )

    assert response["status"] == "PRE_EFFECT_REJECTED"
    assert response["error"] == receiving.REMOTE_COURIER_REFUSAL
    assert reason not in str(response)
    assert "fixture-secret" not in str(response)


def test_remote_consumer_exposes_exact_cac_route_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    response = _remote_delivery(
        tmp_path,
        monkeypatch,
        ChatError("remote target changed before transport acceptance"),
    )

    assert response["error"] == "remote target changed before transport acceptance"


@pytest.mark.parametrize("reason", sorted(receiving.CLAUDE_INBOX_REASONS))
def test_remote_native_miss_reaches_exact_claude_hook_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    def refused(route: Route, payload: dict[str, object]) -> dict[str, object]:
        Inbox(tmp_path, route).prepare()
        return {
            "schema_version": 1,
            "event_id": payload["event_id"],
            "status": "PRE_EFFECT_REJECTED",
            "provider": "claude",
            "error": reason,
        }

    answer = _remote_delivery(tmp_path, monkeypatch, refused)
    route = Registry(tmp_path).routes()[0]
    assert answer["status"] == "TRANSPORT_ACCEPTED"
    assert hook_io.emit_inbox_hook(tmp_path, route, "Stop")
    assert "controlled message" in capsys.readouterr().out
    assert not hook_io.emit_inbox_hook(tmp_path, route, "Stop")
    assert Inbox(tmp_path, route).inspect(str(answer["event_id"]))["event_state"] == "handed_off"


def test_pinned_inbox_never_follows_a_rebound_alias(tmp_path: Path) -> None:
    from dataclasses import replace

    original = replace(
        Route.create(
            provider="claude",
            session_id=str(uuid4()),
            device="fixture",
            cwd=str(tmp_path),
            pid=os.getpid(),
        ),
        logical_alias="fixture-reader",
    )
    registry = Registry(tmp_path)
    registry.upsert(original)
    inbox = Inbox(tmp_path, original)
    event = str(uuid4())
    inbox.put(event, "private fixture", pinned=True)
    inbox.put(str(uuid4()), "alias fixture")
    replacement = replace(original, generation=str(uuid4()))
    registry.upsert(replacement)
    rebound = Inbox(tmp_path, replacement)
    assert [row["message"] for row in rebound.peek()] == ["alias fixture"]
    assert rebound.inspect(event)["event_state"] == "unseen"
    assert rebound.drain(lambda rows: None)
    assert not rebound.drain(lambda rows: pytest.fail("leaked pinned message"))
    for _ in range(32):
        rebound.put(str(uuid4()), "fixture new session", pinned=True)
    with pytest.raises(ChatError, match="inbox is full"):
        rebound.put(str(uuid4()), "fixture overflow", pinned=True)


def test_transient_health_miss_only_retries_read_only_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device="fixture",
        cwd=str(tmp_path),
        pid=os.getpid(),
    )
    Registry(tmp_path).upsert(route)
    calls = []

    def probe(path: Path, payload: dict[str, object], *, timeout: float) -> dict[str, object]:
        assert payload["operation"] == "health" and payload["generation"] == route.generation
        calls.append(timeout)
        if len(calls) == 1:
            raise ChatError("fixture: unavailable")
        return {
            "schema_version": 1,
            "status": "READY",
            "alias": route.alias,
            "generation": route.generation,
        }

    monkeypatch.setattr(wire, "request_socket", probe)
    assert (
        roster.local_targets(tmp_path, handle=session_key("codex", route.session_id))[0].alias
        == route.alias
    )
    assert len(calls) == 2 and calls[1] < calls[0]


def test_miss_refreshes_only_original_device_without_sending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cross_agent_chat.tailnet import TailnetIdentity

    address = "100.64.0.11"
    node = "nFixture"
    identity = TailnetIdentity(self_node_id="nSelf", peers={node: address, "nOther": "100.64.0.12"})
    monkeypatch.setattr(tailnet, "tailnet_identity", lambda: identity)
    calls = []

    def broker(addr: str, payload: dict[str, object], **kwargs: object) -> dict[str, object]:
        assert addr == address and payload["operation"] == "peers"
        calls.append(addr)
        return {
            "schema_version": 1,
            "local_discovery": "complete",
            "peers": [
                {
                    "alias": "claude@fixture:project:reader",
                    "device": "fixture",
                    "project": "project",
                    "provider": "claude",
                    "status": "available",
                    "generation": str(uuid4()),
                    "session_key": session_key("claude", str(uuid4())),
                }
            ],
        }

    monkeypatch.setattr(wire, "request_tailnet", broker)
    miss = sending.RemoteSelectionMiss("fixture", node, address)
    assert miss.choices(tmp_path)[0]["alias"] == "claude@fixture:project:reader"
    identity.peers.clear()
    assert miss.choices(tmp_path) == []
    assert calls == [address]


def test_old_native_courier_does_not_hide_pending_hook_mail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = Route.create(
        provider="claude",
        session_id=str(uuid4()),
        device="fixture",
        cwd=str(tmp_path),
        pid=os.getpid(),
    )
    Registry(tmp_path).upsert(route)
    inbox = Inbox(tmp_path, route)
    event = str(uuid4())
    inbox.put(event, "fixture-body", pinned=True)
    monkeypatch.setattr(
        wire,
        "request_socket",
        lambda *args, **kwargs: {
            "schema_version": 1,
            "status": "INSPECTED",
            "generation": route.generation,
            "courier_version": "0.6.6",
            "courier_incarnation": str(uuid4()),
            "event_state": "no_courier_queue",
        },
    )
    fields, error = tracking._inspect_receiving_courier(tmp_path, route, event)
    assert (
        error is None
        and fields
        and fields["event_state"] == "pending"
        and "fixture-body" not in str(fields)
    )
    assert inbox.drain(lambda rows: None)
    fields, error = tracking._inspect_receiving_courier(tmp_path, route, event)
    assert error is None and fields and fields["event_state"] == "handed_off"
