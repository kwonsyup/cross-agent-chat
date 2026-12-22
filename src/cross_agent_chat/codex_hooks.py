"""Codex's Stop hook and the shared inbox drain."""

from __future__ import annotations

import json
import sys
import time
from contextlib import suppress
from pathlib import Path
from typing import Final, cast

from cross_agent_chat import couriers, hook_io, iterm2_bridge, ownership, wire
from cross_agent_chat.codex import hook_context
from cross_agent_chat.core import SCHEMA_VERSION, ChatError, Registry, Route, valid_uuid
from cross_agent_chat.core import UnknownDeliveryError as UnknownDeliveryError
from cross_agent_chat.native_helper import NativeHelperStore

COURIER_STOP_METADATA_UNKNOWN_REASON: Final = (
    "Codex consumer kind is unknown; Stop delivery was deferred pending authoritative metadata"
)


def drain_hook(provider: str, pid: int, root_value: str | None, event: str) -> None:
    if not wire.presence_is_enabled() or (
        provider == "claude" and hook_io._devin_hook_invocation(pid)
    ):
        return
    try:
        raw = hook_io.hook_input(event)
    except hook_io.ForeignHookInput:
        return
    if (
        raw.get("agent_id")
        or hook_io._codex_child(raw)
        or (event == "Stop" and raw.get("stop_hook_active"))
    ):
        return
    root = wire.state_root(root_value)
    for route in Registry(root).routes():
        if (route.provider, route.session_id, route.pid) == (
            provider,
            raw["session_id"],
            pid,
        ) and ownership._route_current(root, route):
            if (
                provider == "codex"
                and route.client is None
                and hook_io._hook_consumer_kind(raw) != "interactive"
                and hook_io._process_consumer_kind(pid) != "interactive"
            ):
                return
            iterm2_bridge.set_parked(root, route, event == "Stop")
            if hook_io.emit_inbox_hook(root, route, event) and event == "Stop":
                iterm2_bridge.set_parked(root, route, False)
            return


CODEX_STOP_DEADLINE_SECONDS: Final = 2.0


CODEX_STOP_FINISH_MARGIN_SECONDS: Final = 0.05


def _defer_unknown_codex_stop(root: Path, route: Route, *, deadline: float, reason: str) -> None:
    """Record a body-free Stop deferral in the live courier for status reads."""
    timeout = deadline - time.monotonic() - CODEX_STOP_FINISH_MARGIN_SECONDS
    if timeout <= 0:
        return
    with suppress(ChatError):
        wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "defer_stop",
                "generation": route.generation,
                "reason": reason,
            },
            timeout=timeout,
        )


def codex_stop(pid: int, state_root_value: str | None) -> None:
    deadline = time.monotonic() + CODEX_STOP_DEADLINE_SECONDS

    def request_before_deadline(path: Path, payload: dict[str, object]) -> dict[str, object] | None:
        timeout = deadline - time.monotonic() - CODEX_STOP_FINISH_MARGIN_SECONDS
        if timeout <= 0:
            return None
        return wire.request_socket(path, payload, timeout=timeout)

    if not wire.presence_is_enabled():
        return
    raw = hook_io.hook_input("Stop")
    if raw.get("stop_hook_active") is True:
        print("{}", flush=True)
        return
    root = wire.state_root(state_root_value)
    session_id = cast(str, raw["session_id"])
    cwd = cast(str, raw["cwd"])
    routes = [
        route
        for route in Registry(root).routes()
        if route.provider == "codex"
        and route.session_id == session_id
        and route.cwd == cwd
        and route.pid == pid
    ]
    if len(routes) != 1 or not ownership._route_current(root, routes[0]):
        print("{}", flush=True)
        return
    route = routes[0]
    if NativeHelperStore(root).is_helper_lineage(route):
        print("{}", flush=True)
        return
    try:
        health = request_before_deadline(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "health",
                "generation": route.generation,
                "include_delivery_mode": True,
                "include_direct_delivery_mode": True,
                "include_delivery_mechanism": True,
            },
        )
    except ChatError:
        print("{}", flush=True)
        return
    if health is None:
        print("{}", flush=True)
        return
    base_health = {
        "schema_version": SCHEMA_VERSION,
        "status": "READY",
        "generation": route.generation,
        "alias": route.logical_alias or route.alias,
    }
    allowed = {
        frozenset(base_health),
        frozenset((*base_health, "delivery_mode")),
        frozenset((*base_health, "delivery_mode", "direct_delivery_mode")),
        frozenset((*base_health, "delivery_mode", "direct_delivery_mode", "delivery_mechanism")),
        frozenset(
            (
                *base_health,
                "delivery_mode",
                "direct_delivery_mode",
                "delivery_mechanism",
                "consumer_kind",
            )
        ),
        frozenset((*base_health, "consumer_kind")),
        frozenset((*base_health, "delivery_mode", "consumer_kind")),
        frozenset(
            (
                *base_health,
                "delivery_mode",
                "direct_delivery_mode",
                "consumer_kind",
            )
        ),
    }
    if frozenset(health) not in allowed or any(
        health.get(key) != value for key, value in base_health.items()
    ):
        print("{}", flush=True)
        return
    direct_mode = health.get("direct_delivery_mode", health.get("delivery_mode"))
    observed_consumer_kind = health.get("consumer_kind")
    consumer_kind = (
        observed_consumer_kind
        if observed_consumer_kind in {"interactive", "exec"}
        else hook_io._hook_consumer_kind(raw)
    )
    if consumer_kind == "unknown":
        consumer_kind = (
            "interactive" if route.client is not None else hook_io._process_consumer_kind(pid)
        )
    if consumer_kind == "exec":
        try:
            rejected = request_before_deadline(
                wire.socket_path(root, route),
                {
                    "schema_version": SCHEMA_VERSION,
                    "operation": "reject_exec_pending",
                    "generation": route.generation,
                    "consumer_kind": "exec",
                },
            )
            if rejected is not None and rejected.get("status") == "EXEC_PENDING_REJECTED":
                raw_event_ids = rejected.get("event_ids", [])
                couriers._mark_exec_stop_events(
                    root,
                    [
                        valid_uuid(event_id, "event id")
                        for event_id in (raw_event_ids if isinstance(raw_event_ids, list) else [])
                        if isinstance(event_id, str)
                    ],
                    "PRE_EFFECT_REJECTED",
                )
        except ChatError:
            pass
        print("{}", flush=True)
        return
    if consumer_kind != "interactive":
        _defer_unknown_codex_stop(
            root,
            route,
            deadline=deadline,
            reason=COURIER_STOP_METADATA_UNKNOWN_REASON,
        )
        print("{}", flush=True)
        return
    iterm2_bridge.set_parked(root, route, True)
    if hook_io.emit_inbox_hook(root, route, "Stop"):
        iterm2_bridge.set_parked(root, route, False)
        return
    if direct_mode != "codex_stop_bound":
        print("{}", flush=True)
        return
    try:
        peek = request_before_deadline(
            wire.socket_path(root, route),
            {"schema_version": 1, "operation": "peek", "generation": route.generation},
        )
    except ChatError:
        print("{}", flush=True)
        return
    if peek is None:
        print("{}", flush=True)
        return
    raw_messages = peek.get("messages")
    if not isinstance(raw_messages, list) or not raw_messages:
        print("{}", flush=True)
        return
    messages: list[dict[str, str]] = []
    for item in raw_messages:
        if not isinstance(item, dict) or set(item) != {"event_id", "message"}:
            raise ChatError("Codex courier response is invalid")
        event_id = item.get("event_id")
        message = item.get("message")
        if not isinstance(event_id, str) or not isinstance(message, str):
            raise ChatError("Codex courier response is invalid")
        messages.append({"event_id": valid_uuid(event_id, "event id"), "message": message})

    try:
        acknowledged = request_before_deadline(
            wire.socket_path(root, route),
            {
                "schema_version": 1,
                "operation": "ack",
                "generation": route.generation,
                "event_ids": [item["event_id"] for item in messages],
            },
        )
    except UnknownDeliveryError:
        print("acknowledgement outcome unknown; not retried", file=sys.stderr, flush=True)
        print("{}", flush=True)
        return
    except ChatError:
        print("{}", flush=True)
        return
    if acknowledged is None:
        print("{}", flush=True)
        return
    if acknowledged != {
        "schema_version": SCHEMA_VERSION,
        "status": "ACKNOWLEDGED",
        "event_ids": [item["event_id"] for item in messages],
    }:
        print("{}", flush=True)
        return
    print(
        json.dumps(
            {"decision": "block", "reason": hook_context(messages)},
            separators=(",", ":"),
            ensure_ascii=False,
        ),
        flush=True,
    )
