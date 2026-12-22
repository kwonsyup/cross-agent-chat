"""Exact-recipient selection: the opaque token pins node, session key, and generation,
and every send re-checks it against a fresh local identity read before any effect."""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Callable
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest
from support import remote_targets

from cross_agent_chat import roster, tailnet, wire
from cross_agent_chat.core import ChatError, Registry, Route, session_key
from cross_agent_chat.envelope import wrapped_message
from cross_agent_chat.intents import IntentStore
from cross_agent_chat.receiving import receive_remote
from cross_agent_chat.recipient import (
    parse_recipient_token,
    remote_token,
)
from cross_agent_chat.roster import peers
from cross_agent_chat.sending import send
from cross_agent_chat.tailnet import TailnetIdentity
from cross_agent_chat.transport import remote_envelope

SELF_NODE = "nSelf"
OWNER_NODE = "nOwner"
OTHER_NODE = "nOther"
OWNER = "100.64.0.11"
OTHER = "100.64.0.12"


def _source(root: Path, device: str = "imac") -> Route:
    source = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device=device,
        cwd=str(root),
        pid=os.getpid(),
    )
    Registry(root).upsert(source)
    return source


def _peer(alias: str, device: str, handle: str, generation: str) -> dict[str, object]:
    return {
        "alias": alias,
        "provider": "claude",
        "device": device,
        "project": "api",
        "status": "available",
        "generation": generation,
        "session_key": handle,
    }


def _accepted(envelope: dict[str, object]) -> dict[str, object]:
    return {
        "schema_version": 1,
        "event_id": envelope["event_id"],
        "status": "TRANSPORT_ACCEPTED",
        "to": envelope["target_alias"],
        "provider": "claude",
    }


def _unavailable_courier(
    _path: Path, _payload: dict[str, object], **_: object
) -> dict[str, object]:
    raise ChatError("fixture courier is unavailable")


def _authorize(_address: str, payload: dict[str, object], **_: object) -> dict[str, object]:
    return {key: value for key, value in payload.items() if key != "operation"} | {
        "status": "AUTHORIZED"
    }


def _courier(target: Route) -> Callable[..., dict[str, object]]:
    def accept(_path: Path, payload: dict[str, object], **_: object) -> dict[str, object]:
        if payload["operation"] == "health":
            return {
                "schema_version": 1,
                "status": "READY",
                "alias": target.alias,
                "generation": target.generation,
            }
        return {
            "schema_version": 1,
            "event_id": payload["event_id"],
            "status": "TRANSPORT_ACCEPTED",
            "to": target.alias,
            "provider": "codex",
        }

    return accept


def _envelope_for(target: Route, message: str, *, source_generation: str | None = None) -> str:
    return remote_envelope(
        event_id=str(uuid4()),
        source_alias="codex@source:api:source-a1",
        source_generation=source_generation or str(uuid4()),
        target_alias=target.alias,
        generation=target.generation,
        message=message,
    )


def _target(tmp_path: Path) -> Route:
    target = Route.create(
        provider="codex",
        session_id=str(uuid4()),
        device="target",
        cwd=str(tmp_path),
        pid=os.getpid(),
    )
    Registry(tmp_path).upsert(target)
    return target


def test_a_token_send_asks_only_the_selected_node(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unrelated 8-second node cannot hold a selected recipient hostage."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())
    release = threading.Event()
    slow_calls: list[str] = []
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        if payload.get("operation") == "peers":
            if address == OTHER:
                slow_calls.append(address)
                release.wait(timeout)
                raise ChatError("silent neighbor never answered")
            return {
                "schema_version": 1,
                "peers": [_peer("claude@studio:api:api-a1", "studio", handle, generation)],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(roster, "REMOTE_DISCOVERY_TIMEOUT_SECONDS", 8.0)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    try:
        result = send(tmp_path, source, remote_token(OWNER_NODE, handle, generation), "hello")
    finally:
        release.set()

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert result["to"] == "claude@studio:api:api-a1"
    assert deliveries == [OWNER]
    assert slow_calls == []
    assert IntentStore(tmp_path).intents()[0].status == "TRANSPORT_ACCEPTED"


def test_a_clone_claimant_cannot_retarget_a_token_send(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second node presenting the same handle is never even queried."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())
    other_queries: list[str] = []
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            if address == OTHER:
                other_queries.append(address)
                return {
                    "schema_version": 1,
                    "peers": [_peer("claude@laptop:api:api-a1", "laptop", handle, generation)],
                }
            return {
                "schema_version": 1,
                "peers": [_peer("claude@studio:api:api-a1", "studio", handle, generation)],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    result = send(tmp_path, source, remote_token(OWNER_NODE, handle, generation), "hello")

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert deliveries == [OWNER]
    assert other_queries == []


def test_a_complete_listing_with_two_claimants_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same provider session restored on two nodes must refuse, not pick one."""
    handle = session_key("claude", str(uuid4()))

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            device = "studio" if address == OWNER else "laptop"
            return {
                "schema_version": 1,
                "peers": [_peer(f"claude@{device}:api:api-a1", device, handle, str(uuid4()))],
            }
        pytest.fail("a refused listing must not reach the receive boundary")

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(roster, "_local_discovery", lambda *a, **k: ([], True))
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)

    with pytest.raises(ChatError, match="duplicate handles"):
        peers(tmp_path)


def test_a_stale_token_is_replaced_only_by_a_fresh_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Re-selection is a fresh listing minting a fresh token, never a cache."""
    handle = session_key("claude", str(uuid4()))
    stale = str(uuid4())
    live = str(uuid4())
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            return {
                "schema_version": 1,
                "peers": [_peer("claude@studio:api:api-a1", "studio", handle, live)],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER}),
    )
    monkeypatch.setattr(roster, "_local_discovery", lambda *a, **k: ([], True))
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    with pytest.raises(
        ChatError, match="selected recipient could not be verified; nothing was delivered"
    ):
        send(tmp_path, source, remote_token(OWNER_NODE, handle, stale), "hello")
    assert deliveries == []
    assert not (tmp_path / "intents.json").exists()

    listing = peers(tmp_path)
    items = cast(list[dict[str, str]], listing["peers"])
    (item,) = items
    fresh = parse_recipient_token(item["handle"])
    assert fresh is not None
    assert (fresh.scope, fresh.node_id, fresh.handle, fresh.generation) == (
        "remote",
        OWNER_NODE,
        handle,
        live,
    )

    result = send(tmp_path, source, item["handle"], "hello")

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert deliveries == [OWNER]


@pytest.mark.parametrize("include_external", [False, True])
def test_the_selected_node_not_claiming_refuses_before_any_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, include_external: bool
) -> None:
    """The token's node answers but no longer presents the handle: refuse."""
    handle = session_key("claude", str(uuid4()))
    peers_calls: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            peers_calls.append(address)
            return {"schema_version": 1, "peers": []}
        pytest.fail("a refused send must not reach the receive boundary")

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    with pytest.raises(
        ChatError, match="selected recipient could not be verified; nothing was delivered"
    ):
        send(
            tmp_path,
            source,
            remote_token(OWNER_NODE, handle, str(uuid4())),
            "hello",
        )

    assert not (tmp_path / "intents.json").exists()
    # Only the selected node was asked; there is no fallback to another node.
    assert peers_calls == [OWNER]


def test_the_selected_node_serving_other_keys_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The token's node serves unrelated keys; the handle lives elsewhere."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            if address == OWNER:
                return {
                    "schema_version": 1,
                    "peers": [
                        _peer(
                            "claude@studio:other:other-a1",
                            "studio",
                            session_key("claude", str(uuid4())),
                            str(uuid4()),
                        )
                    ],
                }
            return {
                "schema_version": 1,
                "peers": [_peer("claude@laptop:api:api-a1", "laptop", handle, generation)],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    with pytest.raises(
        ChatError, match="selected recipient could not be verified; nothing was delivered"
    ):
        send(tmp_path, source, remote_token(OWNER_NODE, handle, generation), "hello")

    assert deliveries == []
    assert not (tmp_path / "intents.json").exists()


def test_the_selected_node_may_reclaim_its_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refused send leaves no residue: the same token works once the node
    presents the handle again."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())
    claiming = False
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            if claiming:
                return {
                    "schema_version": 1,
                    "peers": [_peer("claude@studio:api:api-a1", "studio", handle, generation)],
                }
            return {"schema_version": 1, "peers": []}
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER}),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)
    token = remote_token(OWNER_NODE, handle, generation)

    with pytest.raises(
        ChatError, match="selected recipient could not be verified; nothing was delivered"
    ):
        send(tmp_path, source, token, "hello")

    claiming = True
    result = send(tmp_path, source, token, "hello")

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert deliveries == [OWNER]


def test_namesakes_on_different_nodes_keep_independent_selections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same alias on two nodes: each token still reaches only its own node."""
    first_handle = session_key("claude", str(uuid4()))
    second_handle = session_key("claude", str(uuid4()))
    first_generation, second_generation = str(uuid4()), str(uuid4())
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            if address == OTHER:
                return {
                    "schema_version": 1,
                    "peers": [
                        _peer(
                            "claude@shared:api:api-a1",
                            "laptop",
                            second_handle,
                            second_generation,
                        )
                    ],
                }
            return {
                "schema_version": 1,
                "peers": [
                    _peer(
                        "claude@shared:api:api-a1",
                        "studio",
                        first_handle,
                        first_generation,
                    )
                ],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    first = send(
        tmp_path, source, remote_token(OWNER_NODE, first_handle, first_generation), "hello"
    )
    second = send(
        tmp_path, source, remote_token(OTHER_NODE, second_handle, second_generation), "hello"
    )

    assert first["status"] == second["status"] == "TRANSPORT_ACCEPTED"
    assert deliveries == [OWNER, OTHER]


def test_a_seeded_recipients_file_has_no_routing_influence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crafted recipients.json claiming another owner is never even read."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())
    path = tmp_path / "recipients.json"
    crafted = json.dumps([{"handle": handle, "endpoints": {OTHER: str(uuid4())}, "seen_at": "x"}])
    path.write_text(crafted + "\n", encoding="utf-8")
    deliveries: list[str] = []

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            return {
                "schema_version": 1,
                "peers": [_peer("claude@studio:api:api-a1", "studio", handle, generation)],
            }
        deliveries.append(address)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    source = _source(tmp_path)

    result = send(tmp_path, source, remote_token(OWNER_NODE, handle, generation), "hello")

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert deliveries == [OWNER]
    assert path.read_text(encoding="utf-8") == crafted + "\n"


def test_no_recipients_file_is_ever_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Listing, sending, and receiving write no durable selection state."""
    handle = session_key("claude", str(uuid4()))
    generation = str(uuid4())

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del timeout
        if payload.get("operation") == "peers":
            return {
                "schema_version": 1,
                "peers": [_peer("claude@studio:api:api-a1", "studio", handle, generation)],
            }
        if payload.get("operation") == "authorize":
            return _authorize(address, payload)
        return _accepted(json.loads(str(payload["envelope"])))

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER}),
    )
    monkeypatch.setattr(roster, "_local_discovery", lambda *a, **k: ([], True))
    monkeypatch.setattr(wire, "request_tailnet", request)
    source = _source(tmp_path)

    listing = peers(tmp_path)
    (item,) = cast(list[dict[str, str]], listing["peers"])
    assert send(tmp_path, source, item["handle"], "hello")["status"] == "TRANSPORT_ACCEPTED"

    target = _target(tmp_path)
    monkeypatch.setattr(
        roster, "_local_discovery", lambda *a, **k: ([_public_target(target)], True)
    )
    monkeypatch.setattr(wire, "request_socket", _courier(target))
    event_id = str(uuid4())
    source_generation = str(uuid4())
    body = wrapped_message(
        "codex@source:api:source-a1",
        remote_token(OWNER_NODE, session_key("codex", str(uuid4())), source_generation),
        "ping",
        event_id,
        "codex",
    )
    envelope = remote_envelope(
        event_id=event_id,
        source_alias="codex@source:api:source-a1",
        source_generation=source_generation,
        target_alias=target.alias,
        generation=target.generation,
        message=body,
    )
    result = receive_remote(tmp_path, envelope, OWNER)

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert not (tmp_path / "recipients.json").exists()


def _public_target(route: Route) -> roster.Target:
    return roster.Target(
        alias=route.alias,
        provider=route.provider,
        device=route.device,
        project=route.project,
        generation=route.generation,
        session_key=session_key(route.provider, route.session_id),
        remote=False,
        session_id=route.session_id,
        cwd=route.cwd,
        pid=route.pid,
    )


def test_inbound_v2_reply_token_binds_the_verified_sender(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A v2 reply token must name a node that maps to the authenticated source."""
    target = _target(tmp_path)
    event_id = str(uuid4())
    source_generation = str(uuid4())
    source_alias = "codex@source:api:source-a1"
    body = wrapped_message(
        source_alias,
        remote_token(OWNER_NODE, session_key("codex", str(uuid4())), source_generation),
        "ping",
        event_id,
        target.provider,
    )
    envelope = remote_envelope(
        event_id=event_id,
        source_alias=source_alias,
        source_generation=source_generation,
        target_alias=target.alias,
        generation=target.generation,
        message=body,
    )

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER}),
    )
    monkeypatch.setattr(
        roster, "_local_discovery", lambda *a, **k: ([_public_target(target)], True)
    )
    monkeypatch.setattr(wire, "request_tailnet", _authorize)
    monkeypatch.setattr(wire, "request_socket", _courier(target))

    result = receive_remote(tmp_path, envelope, OWNER)

    assert result["status"] == "TRANSPORT_ACCEPTED"
    assert not (tmp_path / "recipients.json").exists()


@pytest.mark.parametrize(
    "reply_token",
    (
        pytest.param(
            "wrong-node",
            id="token-node-maps-elsewhere",
        ),
        pytest.param(
            "wrong-generation",
            id="token-generation-mismatched",
        ),
    ),
)
def test_an_inbound_reply_token_that_does_not_match_the_source_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reply_token: str
) -> None:
    """A reply token binding a different node or generation never reaches the
    provider socket."""
    target = _target(tmp_path)
    event_id = str(uuid4())
    source_generation = str(uuid4())
    source_alias = "codex@source:api:source-a1"
    token = remote_token(
        OTHER_NODE if reply_token == "wrong-node" else OWNER_NODE,
        session_key("codex", str(uuid4())),
        str(uuid4()) if reply_token == "wrong-generation" else source_generation,
    )
    body = wrapped_message(source_alias, token, "ping", event_id, target.provider)
    envelope = remote_envelope(
        event_id=event_id,
        source_alias=source_alias,
        source_generation=source_generation,
        target_alias=target.alias,
        generation=target.generation,
        message=body,
    )
    socket_calls: list[dict[str, object]] = []

    def courier(_path: Path, payload: dict[str, object], **_: object) -> dict[str, object]:
        socket_calls.append(payload)
        return _courier(target)(_path, payload)

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(
            self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER, OTHER_NODE: OTHER}
        ),
    )
    monkeypatch.setattr(
        roster, "_local_discovery", lambda *a, **k: ([_public_target(target)], True)
    )
    monkeypatch.setattr(wire, "request_tailnet", _authorize)
    monkeypatch.setattr(wire, "request_socket", courier)

    result = receive_remote(tmp_path, envelope, OWNER)

    assert result["status"] == "PRE_EFFECT_REJECTED"
    assert socket_calls == []


def test_an_inbound_v1_envelope_still_delivers_byte_for_byte(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A legacy raw-handle wrapper has no reply token and delivers unchanged."""
    target = _target(tmp_path)
    event_id = str(uuid4())
    source_alias = "codex@source:api:source-a1"
    body = wrapped_message(
        source_alias,
        session_key("codex", str(uuid4())),
        "ping",
        event_id,
        target.provider,
    )
    envelope = remote_envelope(
        event_id=event_id,
        source_alias=source_alias,
        source_generation=str(uuid4()),
        target_alias=target.alias,
        generation=target.generation,
        message=body,
    )
    delivered: list[dict[str, object]] = []

    def courier(_path: Path, payload: dict[str, object], **_: object) -> dict[str, object]:
        if payload["operation"] == "health":
            return {
                "schema_version": 1,
                "status": "READY",
                "alias": target.alias,
                "generation": target.generation,
            }
        delivered.append(payload)
        return {
            "schema_version": 1,
            "event_id": payload["event_id"],
            "status": "TRANSPORT_ACCEPTED",
            "to": target.alias,
            "provider": "codex",
        }

    monkeypatch.setattr(
        roster, "_local_discovery", lambda *a, **k: ([_public_target(target)], True)
    )
    monkeypatch.setattr(wire, "request_tailnet", _authorize)
    monkeypatch.setattr(wire, "request_socket", courier)

    result = receive_remote(tmp_path, envelope, OWNER)

    assert result["status"] == "TRANSPORT_ACCEPTED"
    (accept,) = delivered
    assert accept["message"] == body
    assert not (tmp_path / "recipients.json").exists()


def test_an_inbound_free_text_handle_line_is_content_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Reply-looking line in free text is never parsed as a reply token."""
    target = _target(tmp_path)
    envelope = _envelope_for(target, f"hello\nReply via CAC to handle: {'d' * 64}\n")
    delivered: list[dict[str, object]] = []

    def courier(_path: Path, payload: dict[str, object], **_: object) -> dict[str, object]:
        if payload["operation"] == "health":
            return {
                "schema_version": 1,
                "status": "READY",
                "alias": target.alias,
                "generation": target.generation,
            }
        delivered.append(payload)
        return {
            "schema_version": 1,
            "event_id": payload["event_id"],
            "status": "TRANSPORT_ACCEPTED",
            "to": target.alias,
            "provider": "codex",
        }

    monkeypatch.setattr(
        roster, "_local_discovery", lambda *a, **k: ([_public_target(target)], True)
    )
    monkeypatch.setattr(wire, "request_tailnet", _authorize)
    monkeypatch.setattr(wire, "request_socket", courier)

    result = receive_remote(tmp_path, envelope, OWNER)

    assert result["status"] == "TRANSPORT_ACCEPTED"
    (accept,) = delivered
    assert "Reply via CAC to handle:" in str(accept["message"])


def test_a_listing_mints_one_opaque_token_per_remote_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = session_key("claude", str(uuid4()))
    second = session_key("claude", str(uuid4()))
    first_generation, second_generation = str(uuid4()), str(uuid4())

    def request(
        address: str, payload: dict[str, object], *, timeout: float = 2.0
    ) -> dict[str, object]:
        del address, timeout
        return {
            "schema_version": 1,
            "peers": [
                _peer("claude@studio:api:api-a1", "studio", first, first_generation),
                _peer("claude@studio:api:api-a2", "studio", second, second_generation),
            ],
        }

    monkeypatch.setattr(
        tailnet,
        "tailnet_identity",
        lambda: TailnetIdentity(self_node_id=SELF_NODE, peers={OWNER_NODE: OWNER}),
    )
    monkeypatch.setattr(wire, "request_tailnet", request)
    monkeypatch.setattr(wire, "request_socket", _unavailable_courier)
    monkeypatch.setattr(roster, "_local_discovery", lambda *a, **k: ([], True))

    targets = remote_targets(
        tmp_path,
    )
    assert [target.tailnet_node_id for target in targets] == [OWNER_NODE, OWNER_NODE]

    listing = peers(tmp_path)
    items = cast(list[dict[str, str]], listing["peers"])
    tokens = [parse_recipient_token(item["handle"]) for item in items]
    assert [(token.scope, token.node_id) for token in tokens if token is not None] == [
        ("remote", OWNER_NODE),
        ("remote", OWNER_NODE),
    ]
    assert {token.handle for token in tokens if token is not None} == {first, second}
    assert {token.generation for token in tokens if token is not None} == {
        first_generation,
        second_generation,
    }
    assert not (tmp_path / "recipients.json").exists()
