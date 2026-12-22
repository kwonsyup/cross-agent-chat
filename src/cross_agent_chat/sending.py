"""Send one message to one exact recipient, locally, to another Mac or to an endpoint."""

from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import Final
from uuid import uuid4

from cross_agent_chat import (
    claude_runtime,
    couriers,
    iterm2_bridge,
    ownership,
    receiving,
    roster,
    tailnet,
    tracking,
    wire,
)
from cross_agent_chat import codex as codex_client
from cross_agent_chat.claude_runtime import AGENTS_TIMEOUT_SECONDS, ClaudeAgentsPreflightTimeout
from cross_agent_chat.core import (
    SCHEMA_VERSION,
    ChatError,
    Inbox,
    KnownBrokers,
    Registry,
    Route,
    bounded_message,
    logical_alias,
    session_key,
    valid_uuid,
)
from cross_agent_chat.core import UnknownDeliveryError as UnknownDeliveryError
from cross_agent_chat.envelope import wrapped_message
from cross_agent_chat.external import ExternalEndpoint
from cross_agent_chat.intents import Intent, IntentStore
from cross_agent_chat.native_helper import NativeHelperStore
from cross_agent_chat.receiving import AUTHORIZE_TIMEOUT_SECONDS, CLAUDE_INBOX_REASONS
from cross_agent_chat.recipient import (
    RecipientToken,
    local_origin,
    local_token,
    parse_recipient_token,
    remote_token,
)
from cross_agent_chat.transport import remote_envelope

OPERATION_TIMEOUT_SECONDS: Final = 260.0


SOURCE_INVENTORY_RETRY_MINIMUM_SECONDS: Final = 1.0


REMOTE_TIMEOUT_SECONDS: Final = (
    roster.HEALTH_TIMEOUT_SECONDS
    + AUTHORIZE_TIMEOUT_SECONDS
    + couriers.ACCEPT_TIMEOUT_SECONDS
    + 5.0
)


REMOTE_LEGACY_REFUSAL: Final = (
    "Receiver refusal stage is unavailable; cause is unknown. Ask the recipient owner to inspect "
    "this event; preserve it and do not replay automatically."
)


def _begin_delivery(
    store: IntentStore,
    source: ownership.SourceIdentity,
    target_key: str,
    target_generation: str,
    *,
    source_alias: str,
    body: str,
    event_id: str,
) -> Intent | None:
    digest = hashlib.sha256(body.encode()).hexdigest()
    # The external entry point holds its source endpoint lock through this send;
    # native callers keep the one-use begin_identity behavior.
    if isinstance(source, ExternalEndpoint):
        existing = store.intent_for_source(
            event_id=event_id, source_key=source.key, source_generation=source.generation
        )
        if existing is not None:
            if (
                existing.target_key,
                existing.target_generation,
                existing.source_alias,
                existing.payload_digest,
            ) != (target_key, target_generation, source_alias, digest):
                raise ChatError("request id was already used with different content or recipient")
            return existing
    store.begin_identity(
        source_key=ownership._source_key(source),
        source_generation=source.generation,
        source_alias=source_alias,
        target_key=target_key,
        target_generation=target_generation,
        payload_digest=digest,
        event_id=event_id,
    )
    return None


def _existing_delivery(root: Path, intent: Intent, target: roster.Target) -> dict[str, object]:
    # A retried request re-reads its recorded intent; a proven late transport
    # receipt settles the row here too.
    intent, late = tracking._confirm_transport_receipt(root, intent)
    payload = {
        "schema_version": SCHEMA_VERSION,
        "event_id": intent.event_id,
        "status": intent.status,
        "to": target.alias,
        "provider": target.provider,
        "delivery_observation": "not_observed",
        "reused_request": True,
        # Current health cannot establish a historical event's receiving path.
        "destination_receiving": roster.destination_receiving(None),
    }
    if late:
        payload["confirmed_late"] = True
    return payload


def canonical_source_alias(
    root: Path, source: ownership.SourceIdentity, *, deadline: float | None = None
) -> str:
    """Return the exact currently live public alias for an authenticated sender."""
    if not ownership._source_current(root, source):
        raise ChatError("sender route changed before transport acceptance")
    if isinstance(source, ExternalEndpoint):
        return source.alias
    if source.provider in {"codex", "devin", "agy", "grok"}:
        return source.logical_alias or source.alias
    attempt_timeout = (
        AGENTS_TIMEOUT_SECONDS
        if deadline is None
        else wire._remaining_operation_timeout(deadline, AGENTS_TIMEOUT_SECONDS)
    )
    try:
        agent = claude_runtime.exact_agent(source.session_id, source.cwd, attempt_timeout)
    except ClaudeAgentsPreflightTimeout:
        if deadline is None:
            raise
        remaining = deadline - time.monotonic()
        if remaining < SOURCE_INVENTORY_RETRY_MINIMUM_SECONDS:
            raise
        agent = claude_runtime.exact_agent(
            source.session_id, source.cwd, min(AGENTS_TIMEOUT_SECONDS, remaining)
        )
    if not ownership._source_current(root, source):
        raise ChatError("sender route changed before transport acceptance")
    return source.logical_alias or claude_runtime.claude_alias(source.device, source.project, agent)


def _source_display_title(
    root: Path, source: ownership.SourceIdentity, deadline: float
) -> str | None:
    """Read an optional title from the existing exact owner's metadata path."""
    if isinstance(source, ExternalEndpoint):
        return None  # Its human-readable name is already in the alias.
    if source.provider == "claude" and source.logical_alias:
        try:
            agents = claude_runtime.claude_agents(
                source.session_id, timeout=couriers.NATIVE_TITLE_TIMEOUT_SECONDS
            )
        except ChatError:
            return None  # a title is only a hint
        return agents[0]["name"] if len(agents) == 1 else None
    if source.provider != "codex":
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 0 or source.profile_root is None:
        return None
    try:
        binary = ownership._courier_owner_binary(root, source)
    except (ChatError, OSError):
        return None
    if binary is None:
        return None
    return codex_client.native_thread_titles(
        binary=binary,
        environment={"CODEX_HOME": source.profile_root},
        thread_ids=[source.session_id],
        deadline=min(deadline, time.monotonic() + couriers.NATIVE_TITLE_TIMEOUT_SECONDS),
    ).get(source.session_id)


def _send_local_target(
    root: Path,
    source: ownership.SourceIdentity,
    target: roster.Target,
    message: str,
    *,
    deadline: float,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
    parked_alias: Route | None = None,
    durable_alias: bool = False,
) -> dict[str, object]:
    if target.provider == "external":
        return _send_external_target(
            root,
            source,
            target,
            message,
            deadline=deadline,
            event_id=event_id,
            source_lock_fd=source_lock_fd,
        )
    if target.session_id is None or target.pid is None or target.cwd is None:
        raise ChatError("target route is incomplete")
    if target.provider == "codex" and target.consumer_kind == "exec":
        raise ChatError(f"{couriers.COURIER_EXEC_PRE_EFFECT_REASON}; nothing was delivered")
    destination = roster.destination_receiving(target)
    source_alias = canonical_source_alias(root, source, deadline=deadline)
    current_routes = Registry(root).routes()
    route_matches = [
        route
        for route in current_routes
        if route.session_id == target.session_id
        and route.generation == target.generation
        and route.pid == target.pid
        and route.cwd == target.cwd
    ]
    if parked_alias is not None:
        route_matches = [parked_alias]
    if len(route_matches) != 1:
        raise ChatError("target changed before transport acceptance")
    target_route = route_matches[0]
    delivery_route = target_route
    if target_route.provider == "codex" and parked_alias is None:
        helper = NativeHelperStore(root).helper_for_original(target_route, current_routes)
        if helper is not None:
            if not ownership._route_current(root, helper):
                raise ChatError("native helper is unavailable")
            delivery_route = helper
    event_id = str(uuid4()) if event_id is None else valid_uuid(event_id, "event id")
    source_token = local_token(root, ownership._source_key(source), source.generation)
    body = wrapped_message(
        source_alias,
        source_token,
        bounded_message(message),
        event_id,
        target.provider,
        source_title=_source_display_title(root, source, deadline),
        reply_alias=source.logical_alias if isinstance(source, Route) else None,
    )
    store = IntentStore(root)
    previous = _begin_delivery(
        store,
        source,
        target.session_key,
        target.generation,
        source_alias=source_alias,
        body=body,
        event_id=event_id,
    )
    if previous is not None:
        return _existing_delivery(root, previous, target)
    if isinstance(source, ExternalEndpoint) and not ownership._source_current(root, source):
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        raise ChatError("sender changed before transport acceptance")
    try:
        # The intents-lock wait inside begin spends this send's deadline too;
        # the accept budget is only what remains after it, never a fresh one.
        timeout = wire._remaining_operation_timeout(deadline, couriers.ACCEPT_TIMEOUT_SECONDS)
    except ChatError:
        # No delivery attempt has started, so the row ends with a known result, not PENDING.
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        raise

    def spool(identifier: str, *, native_unavailable: bool = False) -> dict[str, object]:
        try:
            Inbox(root, target_route).put(
                identifier,
                body,
                offline=parked_alias is not None,
                pinned=target_route.provider == "claude" and not durable_alias,
            )
        except ChatError:
            store.mark(identifier, "PRE_EFFECT_REJECTED")
            raise
        except OSError as error:
            store.mark(identifier, "UNKNOWN_DELIVERY")
            raise UnknownDeliveryError(
                f"local inbox publication is uncertain for event {identifier}"
            ) from error
        store.mark(identifier, "TRANSPORT_ACCEPTED")
        if native_unavailable:
            iterm2_bridge.wake_if_parked(root, target_route, native_wake=False)
        return {
            "schema_version": SCHEMA_VERSION,
            "event_id": identifier,
            "status": "TRANSPORT_ACCEPTED",
            "to": target.alias,
            "provider": target.provider,
            "destination_receiving": roster.destination_receiving(None),
            "queued": True,
        }

    hook_fallback = delivery_route == target_route and (
        target_route.logical_alias is not None or Inbox(root, target_route).path.exists()
    )
    if parked_alias is not None:
        return spool(event_id)
    retry_delay = roster.PRE_EFFECT_RETRY_SECONDS
    while True:
        try:
            response = wire.request_socket(
                wire.socket_path(root, delivery_route),
                {
                    "schema_version": 1,
                    "operation": "accept",
                    "generation": delivery_route.generation,
                    "event_id": event_id,
                    "message": body,
                },
                timeout=timeout,
            )
        except UnknownDeliveryError:
            store.mark(event_id, "UNKNOWN_DELIVERY")
            raise UnknownDeliveryError(
                f"delivery state is unknown for event {event_id}; do not retry automatically"
            ) from None
        except ChatError:
            if hook_fallback:
                return spool(event_id)
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise
        # A busy courier refused before any effect, so the identical frame can be
        # retried within this send's deadline.
        if (
            couriers.pre_effect_error(response, event_id, target.provider)
            != couriers.COURIER_BUSY_PRE_EFFECT_REASON
        ):
            break
        if hook_fallback:
            return spool(event_id)
        paused = wire._pre_effect_retry_pause(deadline, retry_delay)
        if paused is None:
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise ChatError(
                "recipient stayed busy with another delivery until the send "
                "deadline; nothing was delivered; send again"
            )
        retry_delay = paused
        try:
            timeout = wire._remaining_operation_timeout(deadline, couriers.ACCEPT_TIMEOUT_SECONDS)
        except ChatError:
            # The pause can spend the last retry room; the row must not stay PENDING when
            # no further attempt can start.
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise ChatError(
                "recipient stayed busy with another delivery until the send "
                "deadline; nothing was delivered; send again"
            ) from None
    delivery_expected = {
        "schema_version": 1,
        "event_id": event_id,
        "status": "TRANSPORT_ACCEPTED",
        "to": target.alias
        if delivery_route is target_route
        else (delivery_route.logical_alias or delivery_route.alias),
        "provider": delivery_route.provider,
    }
    rejection = couriers.pre_effect_error(response, event_id, target.provider)
    if hook_fallback and target.provider == "claude" and rejection in CLAUDE_INBOX_REASONS:
        return spool(event_id, native_unavailable=True)
    if rejection is not None:
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        # Local courier errors originate in a same-uid process, not a remote peer.
        raise ChatError(f"{rejection}; nothing was delivered; event {event_id}")
    diagnostic = couriers.unknown_delivery_diagnostic(response, event_id, target.provider)
    if diagnostic is not None:
        store.mark(event_id, "UNKNOWN_DELIVERY")
        raise UnknownDeliveryError(
            f"delivery state is unknown for event {event_id}; diagnostic {diagnostic}; "
            "do not retry automatically"
        )
    if response != delivery_expected:
        store.mark(event_id, "UNKNOWN_DELIVERY")
        raise UnknownDeliveryError(
            f"delivery state is unknown for event {event_id}; do not retry automatically"
        )
    store.mark(event_id, "TRANSPORT_ACCEPTED")
    return {
        "schema_version": 1,
        "event_id": event_id,
        "status": "TRANSPORT_ACCEPTED",
        "to": target.alias,
        "provider": target.provider,
        "destination_receiving": destination,
    }


def _names_target(
    token: RecipientToken, target: roster.Target, source: ownership.SourceIdentity
) -> bool:
    """Whether this live session is the one the handle was issued for.

    The handle names a conversation, so it still does after that conversation is
    restarted or resumed in a new process. An external endpoint's generation is part of
    its authorization, and a scoped client is allowed only the exact handles it was given.
    """
    if target.session_key != token.handle:
        return False
    if target.generation == token.generation:
        return True
    scoped = isinstance(source, ExternalEndpoint) and source.allowed_recipients is not None
    return target.provider != "external" and not scoped


def _send_local_token_target(
    root: Path,
    source: ownership.SourceIdentity,
    token: RecipientToken,
    message: str,
    *,
    deadline: float,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
) -> dict[str, object]:
    if token.origin != local_origin(root):
        raise ChatError(
            "recipient token was issued for a different state; "
            "call chat_peers and choose the recipient again"
        )
    matches = [
        target
        for target in (roster._local_endpoint_targets(root, handle=token.handle))
        if _names_target(token, target, source)
    ]
    if len(matches) != 1:
        raise ChatError(
            "recipient is unavailable or changed; nothing was delivered; "
            "call chat_peers and choose the recipient again"
        )
    return _send_local_target(
        root,
        source,
        matches[0],
        message,
        deadline=deadline,
        source_lock_fd=source_lock_fd,
        event_id=event_id,
    )


class RemoteSelectionMiss(ChatError):
    """A pre-send miss. Native MCP may refresh this node for manual selection."""

    def __init__(self, reason: str, node: str, address: str) -> None:
        super().__init__(reason)
        self.node = node
        self.address = address

    def choices(self, root: Path) -> list[dict[str, str]]:
        identity = tailnet.tailnet_identity()
        if identity is None or identity.peers.get(self.node) != self.address:
            return []
        targets, _ = roster._remote_node_targets(
            self.address,
            node_id=self.node,
            known=KnownBrokers(root),
        )
        return [
            {"alias": target.alias, "provider": target.provider, "handle": handle}
            for target in targets[:16]
            if target.remote
            and target.tailnet_node_id == self.node
            and (handle := roster._target_handle_token(root, target)) is not None
        ]


def _send_remote_token_target(
    root: Path,
    source: ownership.SourceIdentity,
    token: RecipientToken,
    message: str,
    *,
    deadline: float,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
) -> dict[str, object]:
    if token.node_id is None:
        raise ChatError("recipient token is invalid")
    identity = tailnet.tailnet_identity()
    if identity is None:
        raise ChatError("Tailscale is unavailable, so the selected recipient cannot be verified")
    address = identity.peers.get(token.node_id)
    if address is None:
        raise ChatError(
            "the selected recipient's device is not on the tailnet; "
            "call chat_peers and choose the recipient again"
        )
    self_node_id = identity.self_node_id
    if self_node_id is None:
        raise ChatError("local Tailscale node identity is unavailable")
    # The token asks only the node that verifiably presented its handle; an
    # unrelated node is never fanned out to and cannot hold the send hostage.
    attested, node_complete = roster._remote_node_targets(
        address,
        min(time.monotonic() + roster.REMOTE_DISCOVERY_TIMEOUT_SECONDS, deadline),
        handle=token.handle,
        node_id=token.node_id,
        known=KnownBrokers(root),
    )
    claimants = [target for target in attested if _names_target(token, target, source)]
    if len(claimants) != 1:
        reason = (
            "recipient is unavailable or changed"
            if node_complete
            else "the selected recipient could not be verified"
        )
        raise RemoteSelectionMiss(
            f"{reason}; nothing was delivered; call chat_peers and choose the recipient again",
            token.node_id,
            address,
        )
    return _send_remote_target(
        root,
        source,
        claimants[0],
        message,
        deadline=deadline,
        self_node_id=self_node_id,
        source_lock_fd=source_lock_fd,
        event_id=event_id,
    )


def _parse_send_recipient(value: str) -> RecipientToken | None:
    """Decide malformed-token refusal only before sender discovery or effects."""
    try:
        return parse_recipient_token(value)
    except ChatError as error:
        raise ChatError(
            "recipient token is invalid; nothing was delivered; "
            "call chat_peers and choose a fresh exact recipient handle"
        ) from error


def _bound_alias_send(
    root: Path,
    source: ownership.SourceIdentity,
    query: str,
    message: str,
    *,
    deadline: float,
    event_id: str | None,
    source_lock_fd: int | None,
) -> dict[str, object] | None:
    try:
        name = logical_alias(query)
    except ChatError:
        return None
    route = Registry(root).bound_alias(name)
    if route is None:
        return None
    if isinstance(source, ExternalEndpoint) and source.allowed_recipients is not None:
        raise ChatError("scoped endpoints require an enrolled generation-pinned handle")
    target = (
        roster._local_target_probe(root, route)
        if route.process_is_live() and Registry(root).current(route)
        else None
    )
    if target is roster.UNSUPPORTED_ROUTE:
        raise ChatError("recipient is not addressable")
    parked = None
    if not isinstance(target, roster.Target):
        parked = route
        target = roster.Target(
            alias=name,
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
    return _send_local_target(
        root,
        source,
        target,
        message,
        deadline=deadline,
        event_id=event_id,
        source_lock_fd=source_lock_fd,
        parked_alias=parked,
        durable_alias=True,
    )


def send(
    root: Path,
    source: ownership.SourceIdentity,
    target_query: str,
    message: str,
    *,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
) -> dict[str, object]:
    deadline = time.monotonic() + OPERATION_TIMEOUT_SECONDS
    token = _parse_send_recipient(target_query)
    if token is not None:
        if token.scope == "local":
            return _send_local_token_target(
                root,
                source,
                token,
                message,
                deadline=deadline,
                source_lock_fd=source_lock_fd,
                event_id=event_id,
            )
        return _send_remote_token_target(
            root,
            source,
            token,
            message,
            deadline=deadline,
            source_lock_fd=source_lock_fd,
            event_id=event_id,
        )
    bound = _bound_alias_send(
        root,
        source,
        target_query,
        message,
        deadline=deadline,
        event_id=event_id,
        source_lock_fd=source_lock_fd,
    )
    if bound is not None:
        return bound
    if re.fullmatch(r"[0-9a-f]{64}", target_query) is not None:
        raise ChatError(
            "recipient handles are now opaque tokens; call chat_peers and send to the fresh handle"
        )
    local, local_complete = roster._local_endpoint_discovery(root)
    if not local_complete:
        raise ChatError(
            "local peer discovery is incomplete; use an exact available recipient handle"
        )
    unanswered: list[str] = []
    remote, remote_complete = roster._remote_discovery(root, unanswered=unanswered)
    if not remote_complete:
        missing = f"; no full answer from {', '.join(unanswered)}" if unanswered else ""
        raise ChatError(
            f"remote peer discovery is incomplete{missing}; use an exact available recipient handle"
        )
    exact_aliases = [
        target for target in [*local, *remote] if target.alias.casefold() == target_query.casefold()
    ]
    if len(exact_aliases) == 1:
        target = exact_aliases[0]
    elif len(exact_aliases) > 1:
        raise ChatError("target is ambiguous or unavailable")
    else:
        local = roster._with_session_titles(root, local, deadline)
        # Discovery can be identity-complete without being title-complete, so missing
        # Codex/endpoint titles cannot prove a name unique. Devin labels are not selectors.
        title_candidates = [
            item for item in [*local, *remote] if item.provider in {"codex", "external"}
        ]
        title_metadata_complete = all(item.title is not None for item in title_candidates)
        if not title_metadata_complete:
            raise ChatError(
                "recipient title metadata is incomplete; "
                "use an exact available recipient handle or full alias"
            )
        exact_titles = [
            item
            for item in title_candidates
            if item.title is not None and item.title.casefold() == target_query.casefold()
        ]
        if len(exact_titles) == 1:
            target = exact_titles[0]
        elif len(exact_titles) > 1:
            raise ChatError("target is ambiguous or unavailable")
        else:
            # Dispatch never fuzzy-matches aliases or titles. Zero exact matches
            # refuse before any intent or provider effect.
            raise ChatError(
                "recipient is not an exact handle, exact alias, or exact title "
                "of one discovered peer; "
                "call chat_peers and choose the recipient"
            )
    if not target.remote:
        return _send_local_target(
            root,
            source,
            target,
            message,
            deadline=deadline,
            source_lock_fd=source_lock_fd,
            event_id=event_id,
        )
    if target.tailnet_node_id is None:
        raise ChatError("remote target route is incomplete")
    # An alias is only a display-time selector: dispatch revalidates the same
    # StableNodeID+handle+generation contract a token send does.
    return _send_remote_token_target(
        root,
        source,
        RecipientToken(
            scope="remote",
            handle=target.session_key,
            generation=target.generation,
            node_id=target.tailnet_node_id,
        ),
        message,
        deadline=deadline,
        source_lock_fd=source_lock_fd,
        event_id=event_id,
    )


def _send_remote_target(
    root: Path,
    source: ownership.SourceIdentity,
    target: roster.Target,
    message: str,
    *,
    deadline: float,
    self_node_id: str,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
) -> dict[str, object]:
    if target.tailnet_address is None:
        raise ChatError("remote target route is incomplete")
    if target.provider == "codex" and target.consumer_kind == "exec":
        raise ChatError(f"{couriers.COURIER_EXEC_PRE_EFFECT_REASON}; nothing was delivered")
    destination = roster.destination_receiving(target)
    source_alias = canonical_source_alias(root, source, deadline=deadline)
    event_id = str(uuid4()) if event_id is None else valid_uuid(event_id, "event id")
    source_token = remote_token(self_node_id, ownership._source_key(source), source.generation)
    body = wrapped_message(
        source_alias,
        source_token,
        bounded_message(message),
        event_id,
        target.provider,
        source_title=_source_display_title(root, source, deadline),
    )
    store = IntentStore(root)
    previous = _begin_delivery(
        store,
        source,
        target.session_key,
        target.generation,
        source_alias=source_alias,
        body=body,
        event_id=event_id,
    )
    if previous is not None:
        return _existing_delivery(root, previous, target)
    if isinstance(source, ExternalEndpoint) and not ownership._source_current(root, source):
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        raise ChatError("sender changed before transport acceptance")
    try:
        # The intents-lock wait inside begin spends this send's deadline too;
        # the remote budget is only what remains after it, never a fresh one.
        timeout = wire._remaining_operation_timeout(deadline, REMOTE_TIMEOUT_SECONDS)
    except ChatError:
        # No delivery attempt has started, so the row ends with a known result, not PENDING.
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        raise
    envelope = remote_envelope(
        event_id=event_id,
        source_alias=source_alias,
        source_generation=source.generation,
        target_alias=target.alias,
        generation=target.generation,
        message=body,
    )
    expected: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id,
        "status": "TRANSPORT_ACCEPTED",
        "to": target.alias,
        "provider": target.provider,
    }
    retry_delay = roster.PRE_EFFECT_RETRY_SECONDS
    while True:
        try:
            response = wire.request_tailnet(
                target.tailnet_address,
                {
                    "schema_version": SCHEMA_VERSION,
                    "operation": "receive",
                    "envelope": envelope,
                },
                timeout=timeout,
            )
        except UnknownDeliveryError as error:
            store.mark(event_id, "UNKNOWN_DELIVERY")
            raise UnknownDeliveryError(
                f"remote delivery state is unknown for event {event_id}; do not retry automatically"
            ) from error
        except ChatError:
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise
        if response != roster.BROKER_CAPACITY_REFUSAL:
            break
        # The broker refused before reading a byte, so the identical envelope can be
        # re-sent within the deadline. Older brokers close instead, which stays UNKNOWN.
        paused = wire._pre_effect_retry_pause(deadline, retry_delay)
        if paused is None:
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise ChatError("recipient broker is at capacity; nothing was delivered; send again")
        retry_delay = paused
        try:
            timeout = wire._remaining_operation_timeout(deadline, REMOTE_TIMEOUT_SECONDS)
        except ChatError:
            # The pause can spend the last retry room; the row must not stay PENDING when
            # no further attempt can start.
            store.mark(event_id, "PRE_EFFECT_REJECTED")
            raise ChatError(
                "recipient broker is at capacity; nothing was delivered; send again"
            ) from None
    rejection = couriers.pre_effect_error(response, event_id, target.provider)
    if rejection is not None:
        store.mark(event_id, "PRE_EFFECT_REJECTED")
        # Older receivers report no phase; do not infer one from their generic refusal.
        if rejection == "remote destination rejected before provider effect":
            rejection = REMOTE_LEGACY_REFUSAL
        detail = (
            "remote target rejected the message before provider effect: "
            f"{rejection}; nothing was delivered; event {event_id}"
        )
        if (
            rejection == "remote target changed before transport acceptance"
            and target.tailnet_node_id
        ):
            raise RemoteSelectionMiss(detail, target.tailnet_node_id, target.tailnet_address)
        raise ChatError(detail)
    diagnostic = couriers.unknown_delivery_diagnostic(response, event_id, target.provider)
    if diagnostic is not None:
        store.mark(event_id, "UNKNOWN_DELIVERY")
        raise UnknownDeliveryError(
            f"remote delivery state is unknown for event {event_id}; diagnostic {diagnostic}; "
            "do not retry automatically"
        )
    if response != expected:
        store.mark(event_id, "UNKNOWN_DELIVERY")
        raise UnknownDeliveryError("remote delivery state is unknown")
    store.mark(event_id, "TRANSPORT_ACCEPTED")
    return {**expected, "destination_receiving": destination}


def _send_external_target(
    root: Path,
    source: ownership.SourceIdentity,
    target: roster.Target,
    message: str,
    *,
    deadline: float,
    event_id: str | None = None,
    source_lock_fd: int | None = None,
) -> dict[str, object]:
    if isinstance(source, ExternalEndpoint) and source_lock_fd is None:
        raise ChatError("external sender effect custody is unavailable; nothing was delivered")
    destination = roster.destination_receiving(target)
    source_alias = canonical_source_alias(root, source, deadline=deadline)
    identifier = str(uuid4()) if event_id is None else valid_uuid(event_id, "event id")
    body = wrapped_message(
        source_alias,
        local_token(root, ownership._source_key(source), source.generation),
        bounded_message(message),
        identifier,
        "external",
        source_title=_source_display_title(root, source, deadline),
    )
    store = IntentStore(root)
    previous = _begin_delivery(
        store,
        source,
        target.session_key,
        target.generation,
        source_alias=source_alias,
        body=body,
        event_id=identifier,
    )
    if previous is not None:
        return _existing_delivery(root, previous, target)
    try:
        if not ownership._source_current(root, source):
            raise ChatError("sender changed before effect; nothing was delivered")
        remaining = wire._remaining_operation_timeout(deadline, 15.0)
        result = receiving._accept_external(
            root,
            target,
            body,
            identifier,
            source_alias,
            source.generation,
            timeout_seconds=remaining,
            source_lock_fd=source_lock_fd,
        )
    except UnknownDeliveryError:
        store.mark(identifier, "UNKNOWN_DELIVERY")
        raise UnknownDeliveryError(
            f"external delivery is unknown for event {identifier}; do not retry"
        ) from None
    except ChatError:
        store.mark(identifier, "PRE_EFFECT_REJECTED")
        raise
    store.mark(identifier, "TRANSPORT_ACCEPTED")
    return {**result, "destination_receiving": destination}
