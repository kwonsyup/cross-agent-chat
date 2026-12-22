"""Negotiated reporting of the ACP-hosted Devin receiving mode."""

from __future__ import annotations

import os
from pathlib import Path
from uuid import uuid4

import pytest
from support import local_target

from cross_agent_chat import couriers, devin, roster, wire
from cross_agent_chat.core import Route
from cross_agent_chat.devin import DevinCurrentBoundary
from cross_agent_chat.intents import IntentStore


def _devin_route(cwd: Path) -> Route:
    return Route.create(
        provider="devin", session_id=str(uuid4()), device="m4", cwd=str(cwd), pid=os.getpid()
    )


def _acp_target(
    *,
    boundary: DevinCurrentBoundary | None = None,
    tool_hook: bool = True,
) -> roster.Target:
    return roster.Target(
        alias="devin@m4:ws",
        provider="devin",
        device="m4",
        project="ws",
        generation=str(uuid4()),
        session_key="b" * 64,
        remote=False,
        delivery_mode="devin_acp_hosted",
        delivery_mechanism="devin_tool_boundary" if tool_hook else "devin_acp_host",
        current_boundary=boundary,
    )


def test_courier_health_reports_the_live_acp_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route = _devin_route(tmp_path)

    def path() -> tuple[object, object]:
        health = couriers.courier_health(tmp_path, route, None)
        return health["delivery_mode"], health["delivery_mechanism"]

    monkeypatch.setattr(devin, "acp_host_observed", lambda *_: True)
    assert path() == ("devin_acp_hosted", "devin_acp_host")
    # The mechanism keeps the evidence that the session's tool hook ran.
    couriers.devin_tool_boundary_path(tmp_path, route).touch(0o600)
    assert path() == ("devin_acp_hosted", "devin_tool_boundary")
    monkeypatch.setattr(devin, "acp_host_observed", lambda *_: False)
    assert path() == ("devin_tool_boundary", "devin_tool_boundary")


def test_acp_hosted_qualifies_parked_wake_active_input_and_while_idle_reply() -> None:
    """The adapter prompts the idle engine; active input needs observed hook evidence."""
    qualify = roster._receiving_qualification
    assert qualify("devin_acp_hosted", "devin_tool_boundary") == (True, True, "while_idle")
    assert qualify("devin_acp_hosted", "devin_acp_host") == (True, False, "while_idle")
    receiving = roster.destination_receiving(_acp_target())
    assert receiving["mode"] == "devin_acp_hosted"
    assert receiving["parked_wake"] is True
    assert receiving["active_turn_input"] is True
    unhooked = roster.destination_receiving(_acp_target(tool_hook=False))
    assert unhooked["parked_wake"] is True
    assert unhooked["active_turn_input"] is False


def test_a_hold_still_narrows_acp_hosted_input_and_never_upgrades_other_modes() -> None:
    """current_boundary narrowing applies unchanged to the new pair, and a
    restriction can never raise a weaker mode's promises."""
    held = roster.destination_receiving(_acp_target(boundary="next_prompt_custom_subagent"))
    assert held["parked_wake"] is True
    assert held["active_turn_input"] is False
    limited = roster.destination_receiving(_acp_target(boundary="root_tools_only"))
    assert limited["active_turn_input"] == "limited"
    deferred = roster.destination_receiving(
        roster.Target(
            alias="devin@m4:ws",
            provider="devin",
            device="m4",
            project="ws",
            generation=str(uuid4()),
            session_key="b" * 64,
            remote=False,
            delivery_mode="devin_stop_or_prompt_bound",
            delivery_mechanism="devin_prompt_bound",
            current_boundary="next_prompt_custom_subagent",
        )
    )
    assert deferred["parked_wake"] is False
    assert deferred["active_turn_input"] is False


def test_reply_delivery_is_while_idle_only_while_the_adapter_is_observed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Devin source whose adapter exited flips back to next_turn."""
    source = _devin_route(tmp_path)
    monkeypatch.setattr(devin, "acp_host_observed", lambda *_args: True)
    assert roster.reply_delivery(tmp_path, source) == "while_idle"
    monkeypatch.setattr(devin, "acp_host_observed", lambda *_args: False)
    assert roster.reply_delivery(tmp_path, source) == "next_turn"


def test_local_health_probe_negotiates_the_acp_host_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """This reader always asks; the courier answers the new pair only when observed."""
    root = tmp_path / "state"
    IntentStore(root)
    route = _devin_route(tmp_path)
    asked: list[dict[str, object]] = []

    def courier(_path: Path, payload: dict[str, object], **_: object) -> dict[str, object]:
        asked.append(payload)
        return {
            "schema_version": 1,
            "status": "READY",
            "generation": route.generation,
            "alias": route.alias,
            "delivery_mode": "devin_acp_hosted",
            "delivery_mechanism": "devin_tool_boundary",
        }

    monkeypatch.setattr(wire, "request_socket", courier)
    target = local_target(root, route)

    assert target is not None
    assert asked[0]["include_devin_acp_host"] is True
    assert target.delivery_mode == "devin_acp_hosted"
    assert roster.destination_receiving(target)["parked_wake"] is True
