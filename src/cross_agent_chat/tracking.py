"""What happened to a message after it was sent."""

from __future__ import annotations

import re
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Final, Literal, cast

from cross_agent_chat import couriers, ownership, tailnet, wire
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    Inbox,
    Registry,
    Route,
    session_key,
    valid_uuid,
)
from cross_agent_chat.intents import DeliveryReceiptStore, Intent, IntentStore
from cross_agent_chat.native_helper import NativeDispatchStore, NativeHelperStore
from cross_agent_chat.recipient import parse_recipient_token

# Inspect stays a read: it may add at most this much to a status call before
# the send's own budgets apply, and it must never be able to stall delivery.
INSPECT_TIMEOUT_SECONDS: Final = 1.0


ReceivingObserver = Literal["original_courier", "native_helper"]


_COURIER_EVENT_STATES: Final = frozenset(
    {"pending", "handed_off", "unseen", "expired", "no_courier_queue", "pre_effect_rejected"}
)


# The failure tokens a remote inspect answer may carry; the requester maps each
# to its own prose, so a peer can never inject body text into a status read.
_RECEIVER_CHECK_ACTION: Final = (
    "check the intended original through its normal provider transcript or "
    "next natural turn on the receiving Mac; do not replay this event"
)


_REMOTE_INSPECT_DETAILS: Final = {
    "original_unavailable": (
        "the recorded original's owner is no longer current; its bound helper "
        "cannot establish a current receiving path. Use the original's normal "
        "resume lifecycle when convenient; do not replay this event"
    ),
    "no_local_receiver": (
        "the recipient node found no live receiver owning the recorded target "
        f"generation; {_RECEIVER_CHECK_ACTION}"
    ),
    "helper_binding_ambiguous": (
        "the recipient node could not resolve the recorded target's native "
        f"helper binding unambiguously; {_RECEIVER_CHECK_ACTION}"
    ),
    "helper_unavailable": (
        "the event was addressed to the recorded target's registered native "
        f"helper, which is not live; {_RECEIVER_CHECK_ACTION}"
    ),
    "courier_unavailable": (
        "the receiving courier on the recipient node did not answer inspect; it "
        f"may predate this observation or have restarted; {_RECEIVER_CHECK_ACTION}"
    ),
    "observation_invalid": (
        "the receiving courier on the recipient node returned an answer that "
        f"was not a valid inspect response; {_RECEIVER_CHECK_ACTION}"
    ),
}


_REMOTE_INSPECT_REASONS: Final = frozenset(_REMOTE_INSPECT_DETAILS)


_REMOTE_INSPECT_REASON_NAMES: Final = {
    "original_unavailable": "remote_original_unavailable",
    "no_local_receiver": "remote_no_receiver",
    "helper_binding_ambiguous": "remote_helper_binding_ambiguous",
    "helper_unavailable": "remote_helper_unavailable",
    "courier_unavailable": "remote_courier_unavailable",
    "observation_invalid": "remote_observation_invalid",
}


def _receiving_unknown(reason: str, detail: str) -> dict[str, object]:
    return {"stage": "unknown", "reason": reason, "detail": detail}


def _receiving_delivery(
    root: Path, routes: list[Route], target_key: str, target_generation: str
) -> tuple[Route | None, Route | None, ReceivingObserver | None, str | None]:
    """Resolve the exact courier a recorded target's event was addressed to.

    Returns ``(original, delivery, observer, failure)``. A live native helper owns
    receiving as on the send path, so only its socket is inspected; a dead,
    ambiguous, or stale binding leaves ``delivery`` None and the result unknown.
    """

    original = next(
        (
            item
            for item in routes
            if session_key(item.provider, item.session_id) == target_key
            and item.generation == target_generation
        ),
        None,
    )
    if original is None:
        return None, None, None, "no_local_receiver"
    if original.provider != "codex" or not any(
        item.state == "REGISTERED"
        and item.original_session_id == original.session_id
        and item.original_generation == original.generation
        for item in NativeHelperStore(root).bindings()
    ):
        return original, original, "original_courier", None
    if not ownership._route_current(root, original):
        return original, None, None, "original_unavailable"
    try:
        helper = NativeHelperStore(root).helper_for_original(original, routes)
    except ChatError:
        return original, None, None, "helper_binding_ambiguous"
    if helper is None or not ownership._route_current(root, helper):
        return original, None, None, "helper_unavailable"
    return original, helper, "native_helper", None


def _pending_fields_valid(raw: dict[str, object]) -> bool:
    if "pending_count" not in raw:
        return "oldest_pending_age_seconds" not in raw
    count = raw.get("pending_count")
    age = raw.get("oldest_pending_age_seconds")
    return (
        isinstance(count, int)
        and not isinstance(count, bool)
        and count >= 0
        and "oldest_pending_age_seconds" in raw
        and (
            age is None
            or (isinstance(age, (int, float)) and not isinstance(age, bool) and age >= 0)
        )
    )


def _inspect_receiving_courier(
    root: Path, route: Route, event_id: str
) -> tuple[dict[str, object] | None, str | None]:
    """One bounded read-only inspect of the courier that would hold the event.

    Returns ``(fields, None)`` with the validated body-free answer, or
    ``(None, reason)``. Nothing is enqueued, woken, acknowledged, or reordered.
    """

    try:
        response = wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "inspect",
                "generation": route.generation,
                "event_id": event_id,
            },
            timeout=INSPECT_TIMEOUT_SECONDS,
        )
    except (ChatError, OSError):
        return None, "courier_unavailable"
    expected = {
        "schema_version",
        "status",
        "generation",
        "courier_version",
        "courier_incarnation",
        "event_state",
    }
    state = response.get("event_state")
    if (
        set(response)
        not in (
            expected,
            expected | {"pending_count", "oldest_pending_age_seconds"},
            expected | {"reason"},
            expected | {"pending_count", "oldest_pending_age_seconds", "reason"},
        )
        or response.get("schema_version") != SCHEMA_VERSION
        or response.get("status") != "INSPECTED"
        or response.get("generation") != route.generation
        or not isinstance(response.get("courier_version"), str)
        or not isinstance(response.get("courier_incarnation"), str)
        or not isinstance(state, str)
        or state not in _COURIER_EVENT_STATES
        or not _pending_fields_valid(response)
        or ("reason" in response and not isinstance(response["reason"], str))
    ):
        return None, "observation_invalid"
    fields: dict[str, object] = {
        "event_state": state,
        "courier_version": response["courier_version"],
        "courier_incarnation": response["courier_incarnation"],
    }
    if state == "no_courier_queue" and route.provider == "claude":
        # Existing Claude couriers know only native sends. Check the receiver's
        # hook inbox before inferring provider handoff from transport acceptance.
        inbox = Inbox(root, route)
        if inbox.path.exists():
            try:
                queued = inbox.inspect(event_id)
            except (ChatError, OSError):
                return None, "observation_invalid"
            if queued["event_state"] != "unseen":
                return {**fields, **queued}, None
    if "pending_count" in response:
        fields["pending_count"] = response["pending_count"]
        fields["oldest_pending_age_seconds"] = response["oldest_pending_age_seconds"]
    if "reason" in response:
        fields["reason"] = response["reason"]
    return fields, None


def _native_dispatch_claim(root: Path, original: Route, helper: Route, event_id: str) -> str | None:
    """The durable claim this exact bound pair recorded for this event.

    A claim only records a possible native effect; it never shows the original
    session consumed the event.
    """

    claims = [
        item
        for item in NativeDispatchStore(root).dispatches()
        if item.event_id == event_id
        and item.helper_session_id == helper.session_id
        and item.helper_generation == helper.generation
        and item.original_session_id == original.session_id
        and item.original_generation == original.generation
    ]
    return claims[0].state if len(claims) == 1 else None


def _receiving_state_observation(
    fields: dict[str, object], intent_status: str, observer: ReceivingObserver
) -> dict[str, object]:
    """Map one validated body-free courier answer to a custody stage."""

    state = fields["event_state"]
    pending_count = fields.get("pending_count")
    pending_age = fields.get("oldest_pending_age_seconds")
    if observer == "native_helper":
        # Helper handoff is only the helper boundary: it is never original
        # dispatch evidence and never original-session consumption.
        holder = "the bound native helper's courier"
        boundary = "the helper session's provider boundary"
    else:
        holder = "the receiving courier"
        boundary = "the provider boundary"
    observation: dict[str, object] = {
        "observer": observer,
        "courier_version": fields["courier_version"],
        "courier_incarnation": fields["courier_incarnation"],
    }
    if state == "pending" and isinstance(pending_count, int):
        observation["stage"] = "pending_in_courier"
        observation["pending_count"] = pending_count
        observation["oldest_pending_age_seconds"] = pending_age
        observation["detail"] = f"{holder} still holds the event; {boundary} has not taken it"
        if isinstance(fields.get("reason"), str):
            observation["reason"] = fields["reason"]
    elif state == "handed_off":
        observation["stage"] = "handed_off"
        if isinstance(pending_count, int):
            observation["pending_count"] = pending_count
            observation["oldest_pending_age_seconds"] = pending_age
        observation["detail"] = (
            f"{holder} recorded handing the event to {boundary}; "
            "that is never evidence the original session consumed it"
        )
        if observer == "native_helper":
            observation["detail"] = (
                f"{observation['detail']}; original forwarding remains unobserved"
            )
    elif (
        state == "no_courier_queue"
        and intent_status == "TRANSPORT_ACCEPTED"
        and observer == "original_courier"
    ):
        # A provider-native route (Claude, direct Devin) accepted the event at transport
        # and has no CAC queue; the provider side now has the message.
        observation["stage"] = "handed_off"
        observation["detail"] = (
            "provider-native delivery completed at transport acceptance; there "
            "is no CAC-held queue to observe"
        )
    elif state == "no_courier_queue":
        # A qualified answer with no queue cannot settle an uncertain send or
        # establish forwarding from a helper to the original session.
        observation["stage"] = "unknown"
        observation["reason"] = "no_courier_queue"
        observation["detail"] = (
            f"{holder} has no CAC-held queue to observe; this does not establish "
            "whether the provider took custody or the original session consumed "
            f"the event; {_RECEIVER_CHECK_ACTION}"
        )
    elif state == "expired":
        observation["stage"] = "expired"
        observation["detail"] = "nobody read the message within seven days, so it was deleted"
    elif state == "unseen":
        observation["stage"] = "unknown"
        observation["reason"] = "no_courier_record"
        observation["detail"] = (
            f"the live {holder} holds no record of the event; a "
            "same-generation courier restart forgets volatile custody"
        )
    elif state == "pre_effect_rejected":
        observation["stage"] = "pre_effect_rejected"
        observation["reason"] = fields.get("reason", couriers.COURIER_EXEC_PENDING_REFUSAL_REASON)
        observation["detail"] = (
            "the receiving courier removed this event before provider handoff; "
            "nothing was delivered"
        )
    else:
        observation["stage"] = "unknown"
        observation["reason"] = "unqualified_state"
        observation["detail"] = f"{holder} reported a state that does not map to a custody stage"
    return observation


def _receiving_observation(
    root: Path, intent: Intent, *, recipient: str | None = None
) -> dict[str, object]:
    """Body-free view of where the recorded target's courier holds this event.

    Reads only volatile courier state; an unreachable answer stays ``unknown``.
    """

    if recipient is not None:
        return _remote_receiving_observation(intent, recipient)
    original, delivery, observer, failure = _receiving_delivery(
        root, Registry(root).routes(), intent.target_key, intent.target_generation
    )
    if failure == "no_local_receiver":
        return _receiving_unknown(
            "no_local_receiver",
            "no live local receiver owns the recorded target generation; inspect "
            "with that receiver's exact matching remote handle (status --recipient "
            "or the chat_status recipient argument), or "
            f"{_RECEIVER_CHECK_ACTION}",
        )
    if failure == "helper_binding_ambiguous":
        return _receiving_unknown(
            "helper_binding_ambiguous",
            "the recorded target's native helper binding is ambiguous; "
            "receiving state is unobservable",
        )
    if failure == "original_unavailable":
        return _receiving_unknown(
            "original_unavailable", _REMOTE_INSPECT_DETAILS["original_unavailable"]
        )
    if failure == "helper_unavailable":
        return _receiving_unknown(
            "helper_unavailable",
            "the event was addressed to the recorded target's registered native "
            "helper, which is not currently live; the original courier was "
            "never offered it, so volatile receiving state is unobservable",
        )
    assert original is not None and delivery is not None and observer is not None
    fields, inspect_failure = _inspect_receiving_courier(root, delivery, intent.event_id)
    if inspect_failure == "courier_unavailable":
        return _receiving_unknown(
            "courier_unavailable",
            "the receiving courier did not answer inspect; it may predate this "
            "observation or have restarted, so volatile receiving state is unobservable",
        )
    if fields is None:
        return _receiving_unknown(
            "observation_invalid",
            "the receiving courier's answer was not a valid inspect response",
        )
    observation = _receiving_state_observation(fields, intent.status, observer)
    if observer == "native_helper":
        claim = _native_dispatch_claim(root, original, delivery, intent.event_id)
        if claim is not None:
            observation["native_dispatch_claim"] = claim
    return observation


def _remote_receiving_observation(intent: Intent, recipient: str) -> dict[str, object]:
    """Observe where the event is on the exact node that presented the recorded target.

    The token must name the recorded target before anything is probed; the probe is
    one bounded read-only broker inspect. Every failure stays ``unknown``.
    """

    token = parse_recipient_token(recipient)
    if token is None or token.scope != "remote" or token.node_id is None:
        raise ChatError(
            "recipient must be an exact remote recipient handle presented for "
            "this event's recorded target"
        )
    # The handle may be from before the conversation restarted; the probe below asks about
    # the exact run this event recorded.
    if token.handle != intent.target_key:
        raise ChatError(
            "recipient does not match this event's recorded target; refusing before any probe"
        )
    identity = tailnet.tailnet_identity()
    if identity is None:
        return _receiving_unknown(
            "remote_unavailable",
            "Tailscale is unavailable, so the recipient node cannot be resolved; "
            f"{_RECEIVER_CHECK_ACTION}",
        )
    address = identity.peers.get(token.node_id)
    if address is None:
        return _receiving_unknown(
            "remote_node_unavailable",
            "the node that presented the recorded recipient is not currently "
            f"online on the tailnet; {_RECEIVER_CHECK_ACTION}",
        )
    try:
        response = wire.request_tailnet(
            address,
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "inspect",
                "event_id": intent.event_id,
                "target_key": intent.target_key,
                "target_generation": intent.target_generation,
            },
            timeout=INSPECT_TIMEOUT_SECONDS,
        )
    except (ChatError, OSError):
        return _receiving_unknown(
            "remote_broker_unavailable",
            "the recipient node's broker did not answer one bounded inspect; it "
            "may be offline, at capacity, or older than this operation; "
            f"{_RECEIVER_CHECK_ACTION}",
        )
    base = {"schema_version", "status", "event_id", "observer"}
    observed = base | {"event_state", "courier_version", "courier_incarnation"}
    observer = response.get("observer")
    raw_receipt = response.get("delivery_receipt")
    receipt = (
        raw_receipt
        if (
            isinstance(raw_receipt, dict)
            and set(raw_receipt) == {"event_id", "recorded_at"}
            and raw_receipt["event_id"] == intent.event_id
            and isinstance(raw_receipt["recorded_at"], str)
        )
        else None
    )
    # A malformed receipt field fails the whole observation rather than being
    # silently dropped.
    receipt_field_valid = ("delivery_receipt" not in response) or receipt is not None
    valid_failure = (
        set(response) <= base | {"reason", "delivery_receipt"}
        and "reason" in response
        and observer == "none"
        and isinstance(response.get("reason"), str)
        and response.get("reason") in _REMOTE_INSPECT_REASONS
        and receipt_field_valid
    )
    valid_observation = (
        isinstance(observer, str)
        and observer in {"original_courier", "native_helper"}
        and observed <= set(response)
        and set(response) - observed
        <= {
            "pending_count",
            "oldest_pending_age_seconds",
            "dispatch_claim",
            "delivery_receipt",
        }
        and ("pending_count" in response) == ("oldest_pending_age_seconds" in response)
        and response.get("dispatch_claim", "UNKNOWN") == "UNKNOWN"
        and isinstance(response.get("courier_version"), str)
        and isinstance(response.get("courier_incarnation"), str)
        and isinstance(response.get("event_state"), str)
        and response.get("event_state") in _COURIER_EVENT_STATES
        and _pending_fields_valid(response)
        and receipt_field_valid
    )
    if (
        response.get("schema_version") != SCHEMA_VERSION
        or response.get("status") != "INSPECTED"
        or response.get("event_id") != intent.event_id
        or not (valid_failure or valid_observation)
    ):
        return _receiving_unknown(
            "remote_observation_invalid",
            "the recipient node's answer was not a valid inspect response; "
            f"{_RECEIVER_CHECK_ACTION}",
        )
    if observer == "none":
        reason = cast(str, response["reason"])
        observation = _receiving_unknown(
            _REMOTE_INSPECT_REASON_NAMES[reason], _REMOTE_INSPECT_DETAILS[reason]
        )
        if receipt is not None:
            observation["delivery_receipt"] = receipt
        return observation
    fields = {
        "event_state": response["event_state"],
        "courier_version": response["courier_version"],
        "courier_incarnation": response["courier_incarnation"],
    }
    if "pending_count" in response:
        fields["pending_count"] = response["pending_count"]
        fields["oldest_pending_age_seconds"] = response["oldest_pending_age_seconds"]
    observation = _receiving_state_observation(
        fields, intent.status, cast(ReceivingObserver, observer)
    )
    if "dispatch_claim" in response:
        observation["native_dispatch_claim"] = "UNKNOWN"
    if receipt is not None:
        observation["delivery_receipt"] = receipt
    return observation


def inspect_remote_receiving(
    root: Path, *, event_id: str, target_key: str, target_generation: str
) -> dict[str, object]:
    """Answer one ACL-permitted broker inspect with this node's read-only observation.

    The requester re-derives every verdict locally; nothing here changes state.
    """

    identifier = valid_uuid(event_id, "event id")
    if re.fullmatch(r"[0-9a-f]{64}", target_key) is None:
        raise ChatError("Tailnet broker request is invalid")
    generation = valid_uuid(target_generation, "target generation")
    answer: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "status": "INSPECTED",
        "event_id": identifier,
    }
    # This node's own transport receipt is proof independent of courier liveness;
    # it uses the same (event, target) binding the requester authenticated.
    try:
        receipt = DeliveryReceiptStore(root).receipt_for(
            event_id=identifier, target_key=target_key, target_generation=generation
        )
    except ChatError:
        receipt = None
    if receipt is not None:
        answer["delivery_receipt"] = {
            "event_id": identifier,
            "recorded_at": receipt["recorded_at"],
        }
    original, delivery, observer, failure = _receiving_delivery(
        root, Registry(root).routes(), target_key, generation
    )
    if delivery is None or observer is None:
        return {**answer, "observer": "none", "reason": failure or "no_local_receiver"}
    fields, inspect_failure = _inspect_receiving_courier(root, delivery, identifier)
    if fields is None:
        return {**answer, "observer": "none", "reason": inspect_failure or "courier_unavailable"}
    answer.update({"observer": observer, **fields})
    if (
        observer == "native_helper"
        and original is not None
        and _native_dispatch_claim(root, original, delivery, identifier) is not None
    ):
        answer["dispatch_claim"] = "UNKNOWN"
    return answer


# Custody values a late transport receipt may still settle. Known results never
# change; RESOLVED_BY_OWNER is settled by the transport's mark precedence.
_LATE_UPGRADABLE_STATUSES: Final = frozenset({"PENDING", "REMOTE_AUTHORIZED", "UNKNOWN_DELIVERY"})


def _receipt_late_flag(root: Path, intent: Intent) -> bool:
    """Whether this event's transport receipt carries a late-confirmation mark."""
    try:
        receipt = DeliveryReceiptStore(root).receipt_for(
            event_id=intent.event_id,
            target_key=intent.target_key,
            target_generation=intent.target_generation,
        )
    except ChatError:
        return False
    return isinstance(receipt, dict) and receipt.get("confirmed") is not None


def _confirm_transport_receipt(root: Path, intent: Intent) -> tuple[Intent, bool]:
    """Settle an unknown result from the transport's own exact receipt, once.

    A courier records its receipt before answering, so a caller that timed out or
    died still finds the proof here. Only an exact (event id, target key, target
    generation) match upgrades the row, and the receipt is marked late so later reads
    show it. Returns the row to report and whether an upgrade happened.
    """
    if intent.status not in _LATE_UPGRADABLE_STATUSES:
        return intent, _receipt_late_flag(root, intent)
    try:
        receipt = DeliveryReceiptStore(root).receipt_for(
            event_id=intent.event_id,
            target_key=intent.target_key,
            target_generation=intent.target_generation,
        )
    except ChatError:
        # A receipt that fails validation is no proof; it must not wedge the
        # read or settle anything on a parse that could not be trusted.
        return intent, False
    if receipt is None:
        return intent, False
    try:
        IntentStore(root).mark(intent.event_id, "TRANSPORT_ACCEPTED")
    except (ChatError, OSError):
        # An unwritable store cannot durably settle the row; report the recorded state
        # rather than failing the whole status read.
        return intent, False
    # The durable upgrade already landed; the lateness annotation is
    # best-effort bookkeeping on top of it.
    with suppress(ChatError, OSError):
        DeliveryReceiptStore(root).confirm(intent.event_id, from_status=intent.status)
    return replace(intent, status="TRANSPORT_ACCEPTED"), True


def _event_status_payload(
    root: Path, intent: Intent, *, recipient: str | None = None
) -> dict[str, object]:
    intent, late = _confirm_transport_receipt(root, intent)
    payload = {
        "schema_version": SCHEMA_VERSION,
        "event_id": intent.event_id,
        "status": intent.status,
        "source_alias": intent.source_alias,
        "target_handle": intent.target_key,
        "target_generation": intent.target_generation,
        "timestamp": intent.timestamp,
        "delivery_observation": "not_observed",
        "receiving_observation": _receiving_observation(root, intent, recipient=recipient),
    }
    observation = payload["receiving_observation"]
    if (
        intent.status == "TRANSPORT_ACCEPTED"
        and isinstance(observation, dict)
        and observation.get("stage") == "pre_effect_rejected"
    ):
        with suppress(ChatError, OSError):
            IntentStore(root).mark(intent.event_id, "PRE_EFFECT_REJECTED")
        payload["status"] = "PRE_EFFECT_REJECTED"
        payload["delivery_observation"] = "pre_effect_rejected"
        return payload
    if intent.status in _LATE_UPGRADABLE_STATUSES:
        # The receiving node reports its own transport receipt over the authenticated
        # inspect channel under the same (event, target) binding, so this is still proof.
        observation = payload["receiving_observation"]
        receipt = observation.get("delivery_receipt") if isinstance(observation, dict) else None
        if isinstance(receipt, dict) and receipt.get("event_id") == intent.event_id:
            try:
                IntentStore(root).mark(intent.event_id, "TRANSPORT_ACCEPTED")
            except (ChatError, OSError):
                # The remote proof is real, but an unwritable store cannot durably settle it;
                # report the recorded state instead.
                return payload
            payload["status"] = "TRANSPORT_ACCEPTED"
            payload["confirmed_late"] = True
            return payload
    if late:
        payload["confirmed_late"] = True
    return payload


def event_status(
    root: Path, source: ownership.SourceIdentity, event_id: str, *, recipient: str | None = None
) -> dict[str, object]:
    """Return body-free custody state for one exact authenticated source event.

    ``recipient`` is the exact remote handle that presented the recorded
    target; supplying it asks that one node for its own volatile observation.
    """
    if not ownership._source_current(root, source):
        raise ChatError("event is unavailable")
    intent = IntentStore(root).intent_for_source(
        event_id=event_id,
        source_key=ownership._source_key(source),
        source_generation=source.generation,
    )
    if intent is None:
        raise ChatError("event is unavailable")
    return _event_status_payload(root, intent, recipient=recipient)


def owner_event_status(
    root: Path, event_id: str, *, recipient: str | None = None
) -> dict[str, object]:
    """Body-free status for one owner-side event id.

    Reads the same row and observation as ``event_status`` and may record a proven
    late transport receipt; nothing is sent or woken. ``recipient`` asks that exact
    remote node for its own read.
    """

    identifier = valid_uuid(event_id, "event id")
    intent = IntentStore(root).lookup(identifier)
    if intent is None:
        raise ChatError("event is unavailable")
    return _event_status_payload(root, intent, recipient=recipient)
