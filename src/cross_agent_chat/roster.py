"""Find peers on this Mac and on others, and describe how each can receive."""

from __future__ import annotations

import re
import socket
import time
from collections.abc import Collection
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Final, Literal, cast

from cross_agent_chat import (
    claude_runtime,
    couriers,
    devin,
    iterm2_bridge,
    ownership,
    tailnet,
    wire,
)
from cross_agent_chat import codex as codex_client
from cross_agent_chat.claude_runtime import AGENTS_TIMEOUT_SECONDS
from cross_agent_chat.codex import CodexConsumerKind
from cross_agent_chat.core import (
    CODEX_ALIAS_DIGEST_LENGTH,
    PROVIDERS,
    SCHEMA_VERSION,
    ChatError,
    KnownBrokers,
    Provider,
    Registry,
    Route,
    session_key,
    valid_device,
    valid_name,
    valid_uuid,
)
from cross_agent_chat.core import UnknownDeliveryError as UnknownDeliveryError
from cross_agent_chat.devin import DEVIN_CURRENT_BOUNDARIES, DevinCurrentBoundary
from cross_agent_chat.external import ExternalEndpoint, ExternalEndpointStore
from cross_agent_chat.native_helper import NativeHelperStore
from cross_agent_chat.recipient import local_token, remote_token
from cross_agent_chat.tailnet import TAILNET_PORT, TailnetIdentity

# A broker that refuses a connection does so before reading any request byte,
# so the refusal proves no effect and cannot be mistaken for a response.
BROKER_CAPACITY_REFUSAL: Final[dict[str, object]] = {
    "schema_version": SCHEMA_VERSION,
    "status": "REFUSED",
    "detail": "recipient broker is at capacity",
}


HEALTH_TIMEOUT_SECONDS: Final = AGENTS_TIMEOUT_SECONDS + 2.0


REMOTE_DISCOVERY_TIMEOUT_SECONDS: Final = HEALTH_TIMEOUT_SECONDS + 5.0


# A node of unknown OS is rarely a Mac; one that is running CAC connects well within this.
UNVERIFIED_NODE_SECONDS: Final = 0.5


# Retry bounds for a provably pre-effect refusal (a busy courier, or a broker that
# refused admission before reading a byte). The room only gates starting another
# attempt; one whose provider answer outlives the deadline still ends UNKNOWN.
PRE_EFFECT_RETRY_SECONDS: Final = 0.25


LOCAL_DISCOVERY_WORKERS: Final = 32


LOCAL_DISCOVERY_TIMEOUT_SECONDS: Final = HEALTH_TIMEOUT_SECONDS


PEER_PROVIDERS: Final = PROVIDERS | {"external"}
# Providers 0.7.1 and older know. Rows for any other go in a separate list, which those
# versions ignore, rather than make their whole listing incomplete.
FIRST_PROVIDERS: Final = frozenset({"claude", "codex", "devin", "agy", "external"})


# Every broker since 0.6.0 answers this request. New roster fields need no new flag:
# readers ignore what they do not know. The flags are what 0.6 brokers require.
PEERS_REQUEST: Final[dict[str, object]] = {
    "schema_version": SCHEMA_VERSION,
    "operation": "peers",
    "include_delivery_mode": True,
    "include_delivery_mechanism": True,
    "include_owning_daemon": True,
    "include_devin_tool_boundary": True,
    "include_devin_acp_host": True,
    "include_current_boundary": True,
    "include_devin": True,
    "include_agy": True,
    "include_external": True,
    "include_local_discovery": True,
}


@dataclass(frozen=True, slots=True)
class Target:
    alias: str
    provider: Provider | Literal["external"]
    device: str
    project: str
    generation: str
    session_key: str
    remote: bool
    session_id: str | None = None
    cwd: str | None = None
    pid: int | None = None
    tailnet_address: str | None = None
    tailnet_node_id: str | None = None
    delivery_mode: couriers.DeliveryMode | None = None
    delivery_mechanism: couriers.DeliveryMechanism | None = None
    title: str | None = None
    current_boundary: DevinCurrentBoundary | None = None
    consumer_kind: CodexConsumerKind | None = None
    iterm_session_id: str | None = None
    pane_title: str | None = None

    def public(self) -> dict[str, str]:
        result = {
            "alias": self.alias,
            "provider": self.provider,
            "device": self.device,
            "project": self.project,
            "status": "available",
            "delivery_mode": self.delivery_mode or "unknown",
            "delivery_mechanism": self.delivery_mechanism or "unknown",
        }
        if self.title is not None:
            result["title"] = self.title
        elif self.provider == "devin":
            # Devin has no provider title, so same-folder Devin rows would look identical.
            result["title"] = _devin_display_title(self.session_key)
        if self.provider == "codex" and self.consumer_kind is not None:
            result["consumer_kind"] = self.consumer_kind
        # Its absence means "unobserved", never "held".
        if self.current_boundary is not None:
            result["current_boundary"] = self.current_boundary
        return result


class _UnsupportedRoute:
    """A live route whose session the provider cannot address as a peer."""


UNSUPPORTED_ROUTE: Final = _UnsupportedRoute()


def _local_target_probe(
    root: Path, route: Route, *, timeout: float = HEALTH_TIMEOUT_SECONDS, retry_health: bool = True
) -> Target | _UnsupportedRoute | None:
    if not route.cwd_is_available():
        return None
    deadline = time.monotonic() + timeout
    try:
        response = wire.request_socket(
            wire.socket_path(root, route),
            {
                "schema_version": 1,
                "operation": "health",
                "generation": route.generation,
                "include_delivery_mode": True,
                "include_delivery_mechanism": True,
                "include_owning_daemon": True,
                "include_devin_tool_boundary": True,
                "include_devin_acp_host": True,
                "include_current_boundary": True,
            },
            timeout=timeout,
        )
    except ChatError:
        # Health is read-only. Never retry a stale or malformed READY response.
        if retry_health and deadline - time.monotonic() > PRE_EFFECT_RETRY_SECONDS:
            time.sleep(PRE_EFFECT_RETRY_SECONDS)
            if ownership._route_current(root, route):
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    return _local_target_probe(root, route, timeout=remaining, retry_health=False)
        return None
    if (
        response.get("schema_version") == SCHEMA_VERSION
        and response.get("status") == "UNSUPPORTED"
        and response.get("generation") == route.generation
        and set(response) == {"schema_version", "status", "generation"}
    ):
        # Reported but never a target: an unaddressable session cannot affect discovery
        # of the remaining routes.
        return UNSUPPORTED_ROUTE
    alias = response.get("alias")
    observed_mode = response.get("delivery_mode")
    observed_mechanism = response.get("delivery_mechanism")
    observed_consumer_kind = response.get("consumer_kind")
    if (
        response.get("schema_version") != SCHEMA_VERSION
        or response.get("status") != "READY"
        or response.get("generation") != route.generation
        or not isinstance(alias, str)
    ):
        return None
    if route.logical_alias:
        if route.logical_alias != alias:
            return None
    elif route.provider == "codex":
        if alias != route.alias:
            return None
    elif route.provider == "claude":
        prefix = f"claude@{route.device}:{route.project}:"
        shortened = prefix[:115] + "~" + session_key("claude", route.session_id)[:12]
        if not alias.startswith(prefix) and not (len(prefix) > 115 and alias == shortened):
            return None
    elif alias != route.alias:
        return None
    pane = iterm2_bridge.pane_identity(root, route)
    try:
        return Target(
            iterm_session_id=pane.get("iterm_session_id"),
            pane_title=pane.get("pane_title"),
            alias=valid_name(alias, "route alias"),
            provider=route.provider,
            device=route.device,
            project=route.project,
            generation=route.generation,
            session_key=session_key(route.provider, route.session_id),
            remote=False,
            session_id=route.session_id,
            cwd=route.cwd,
            pid=route.pid,
            delivery_mode=(
                cast(couriers.DeliveryMode, observed_mode)
                if observed_mode in couriers.DELIVERY_MODES
                else None
            ),
            delivery_mechanism=(
                cast(couriers.DeliveryMechanism, observed_mechanism)
                if observed_mechanism in couriers.DELIVERY_MECHANISMS
                else None
            ),
            consumer_kind=(
                cast(CodexConsumerKind, observed_consumer_kind)
                if route.provider == "codex" and observed_consumer_kind in couriers.CONSUMER_KINDS
                else None
            ),
            # The reader shares the state directory, so the local boundary is read directly:
            # current even when an older courier cannot answer the negotiated field.
            current_boundary=(
                couriers._devin_current_boundary(root, route) if route.provider == "devin" else None
            ),
        )
    except ChatError:
        return None


def _local_target_before_deadline(
    root: Path, route: Route, deadline: float
) -> Target | _UnsupportedRoute | None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return None
    return _local_target_probe(root, route, timeout=min(HEALTH_TIMEOUT_SECONDS, remaining))


def _discoverable_routes(
    root: Path, *, handle: str | None = None, providers: Collection[str] = PEER_PROVIDERS
) -> list[Route]:
    helpers = NativeHelperStore(root)
    return [
        route
        for route in Registry(root).routes()
        if (handle is None or session_key(route.provider, route.session_id) == handle)
        and route.provider in providers
        and route.process_is_live()
        and route.cwd_is_available()
        and not helpers.is_helper_lineage(route)
    ]


def _unanswered_local(root: Path, targets: list[Target]) -> list[str]:
    """Name the live local sessions a listing is missing."""
    answered = {target.session_key for target in targets}
    return [
        f"{route.logical_alias or route.alias} (this Mac)"
        for route in _discoverable_routes(root)
        if session_key(route.provider, route.session_id) not in answered
    ]


def _local_discovery(
    root: Path, *, handle: str | None = None, providers: Collection[str] = PEER_PROVIDERS
) -> tuple[list[Target], bool]:
    """Retain healthy rows and whether every eligible local route reported."""
    routes = _discoverable_routes(root, handle=handle, providers=providers)
    if not routes:
        return [], True
    deadline = time.monotonic() + LOCAL_DISCOVERY_TIMEOUT_SECONDS
    workers = ThreadPoolExecutor(max_workers=min(LOCAL_DISCOVERY_WORKERS, len(routes)))
    futures: list[Future[Target | _UnsupportedRoute | None]] = []
    results: list[Target | _UnsupportedRoute | None] = [None] * len(routes)
    future_indexes: dict[Future[Target | _UnsupportedRoute | None], int] = {}
    try:
        for index, route in enumerate(routes):
            if time.monotonic() >= deadline:
                break
            future = workers.submit(_local_target_before_deadline, root, route, deadline)
            futures.append(future)
            future_indexes[future] = index
        remaining = deadline - time.monotonic()
        if remaining > 0:
            try:
                for future in as_completed(futures, timeout=remaining):
                    results[future_indexes[future]] = future.result()
            except FuturesTimeoutError:
                pass
    finally:
        for future in futures:
            future.cancel()
        workers.shutdown(wait=False, cancel_futures=True)
    targets = [target for target in results if isinstance(target, Target)]
    # Missing, queued and unsubmitted probes all leave a non-target slot.
    # UNSUPPORTED is diagnostic only: it is not a stable signal, so it must
    # not complete discovery while a live route could still hide a namesake.
    return targets, len(targets) == len(routes)


def local_targets(root: Path, *, handle: str | None = None) -> list[Target]:
    return (_local_discovery(root) if handle is None else _local_discovery(root, handle=handle))[0]


def unsupported_local_sessions(root: Path) -> list[str]:
    """Aliases of live local routes the provider cannot address as peers."""

    if not root.exists():
        return []
    aliases: list[str] = []
    for route in Registry(root).routes():
        if route.provider != "claude" or not route.process_is_live():
            continue
        path = wire.socket_path(root, route)
        if not path.exists():
            continue
        try:
            response = wire.request_socket(
                path,
                {
                    "schema_version": SCHEMA_VERSION,
                    "operation": "health",
                    "generation": route.generation,
                },
                timeout=HEALTH_TIMEOUT_SECONDS,
            )
        except ChatError:
            continue
        if (
            response.get("status") == "UNSUPPORTED"
            and response.get("generation") == route.generation
        ):
            aliases.append(route.alias)
    return aliases


def _with_claude_titles(root: Path, targets: list[Target]) -> list[Target]:
    """Name aliased Claude sessions; an unaliased one already carries its name in the alias."""
    aliased = {
        route.session_id
        for route in Registry(root).routes()
        if route.provider == "claude" and route.logical_alias
    }
    if not any(not target.remote and target.session_id in aliased for target in targets):
        return targets
    try:
        names = {
            agent["session_id"]: agent["name"]
            for agent in claude_runtime.claude_agents(timeout=couriers.NATIVE_TITLE_TIMEOUT_SECONDS)
        }
    except ChatError:
        return targets  # a title is only a hint
    return [
        replace(target, title=names.get(target.session_id or ""))
        if not target.remote and target.session_id in aliased
        else target
        for target in targets
    ]


def _with_session_titles(root: Path, targets: list[Target], deadline: float) -> list[Target]:
    """Add optional title hints after courier health, never as route authority."""
    targets = _with_claude_titles(root, targets)
    groups: dict[tuple[Path, str], list[Target]] = {}
    routes = Registry(root).routes()
    for target in targets:
        if target.provider != "codex" or target.pid is None or target.session_id is None:
            continue
        route_matches = [
            route
            for route in routes
            if route.provider == "codex"
            and route.pid == target.pid
            and route.session_id == target.session_id
            and route.generation == target.generation
        ]
        if len(route_matches) != 1:
            continue
        profile = route_matches[0].profile_root or ownership.recipient_profile_root("codex")
        if not ownership._route_owner_current(root, route_matches[0]):
            continue
        try:
            binary = ownership.recipient_owner_identity("codex", target.pid, profile)[1]
        except (ChatError, OSError):
            fallback = ownership._provider_binary("codex")
            if fallback is None:
                continue
            binary = fallback
        groups.setdefault((binary, profile), []).append(target)
    titles: dict[str, str] = {}
    for (binary, profile), group in groups.items():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        titles.update(
            codex_client.native_thread_titles(
                binary=binary,
                environment={"CODEX_HOME": profile},
                thread_ids=[target.session_id for target in group if target.session_id is not None],
                deadline=time.monotonic() + min(remaining, couriers.NATIVE_TITLE_TIMEOUT_SECONDS),
            )
        )
    return [
        target
        if target.remote or target.provider != "codex"
        else replace(target, title=titles.get(target.session_id or ""))
        for target in targets
    ]


def _targets_from_tailnet(
    address: str, raw: object, node_id: str | None = None
) -> tuple[list[Target], bool]:
    """Parse another Mac's roster, and whether every row in it was understood.

    Unknown fields are ignored, so a newer Mac can add some without negotiating. A row
    this version cannot address still counts: it may share a name with one it can.
    """
    items = raw.get("peers") if isinstance(raw, dict) else None
    more = raw.get("more_peers", []) if isinstance(raw, dict) else None
    if not isinstance(raw, dict) or not isinstance(items, list) or not isinstance(more, list):
        raise ChatError("Tailnet peer returned invalid discovery")
    targets: list[Target] = []
    understood = True
    for raw_item in cast(list[object], [*items, *more]):
        if not isinstance(raw_item, dict):
            raise ChatError("Tailnet peer returned invalid discovery")
        item = cast(dict[str, object], raw_item)
        required = [
            item.get(field)
            for field in ("alias", "provider", "device", "project", "generation", "session_key")
        ]
        if not all(isinstance(value, str) for value in required):
            raise ChatError("Tailnet peer returned invalid discovery")
        alias, provider, device, project, generation, key = cast(list[str], required)
        if re.fullmatch(r"[0-9a-f]{64}", key) is None:
            raise ChatError("Tailnet peer returned invalid discovery")
        if provider not in PEER_PROVIDERS or item.get("status") != "available":
            understood = False
            continue

        def known(field: str, values: Collection[str], row: dict[str, object] = item) -> Any:
            value = row.get(field)
            return value if isinstance(value, str) and value in values else None

        title = item.get("title")
        targets.append(
            Target(
                alias=valid_name(alias, "remote alias"),
                provider=cast(Provider | Literal["external"], provider),
                device=valid_device(device),
                project=valid_name(project, "remote project"),
                generation=valid_uuid(generation, "route generation"),
                session_key=key,
                remote=True,
                tailnet_address=address,
                tailnet_node_id=node_id,
                delivery_mode=known("delivery_mode", couriers.DELIVERY_MODES),
                delivery_mechanism=known("delivery_mechanism", couriers.DELIVERY_MECHANISMS),
                consumer_kind=(
                    known("consumer_kind", couriers.CONSUMER_KINDS) if provider == "codex" else None
                ),
                title=valid_name(title, "remote title") if isinstance(title, str) else None,
                current_boundary=(
                    known("current_boundary", DEVIN_CURRENT_BOUNDARIES)
                    if provider == "devin"
                    else None
                ),
            )
        )
    return targets, understood


UNTITLED_RETRY_SECONDS: Final = 3.0


def _remote_node_targets(
    address: str,
    deadline: float | None = None,
    *,
    handle: str | None = None,
    node_id: str | None = None,
    known: KnownBrokers | None = None,
) -> tuple[list[Target], bool]:
    """Ask one Mac for its roster, and whether every session there answered.

    ``known`` remembers the node the moment anything on it takes the request.
    """
    if deadline is None:
        deadline = time.monotonic() + REMOTE_DISCOVERY_TIMEOUT_SECONDS

    def ask(request: dict[str, object], until: float) -> tuple[list[Target], bool]:
        return _ask_roster(address, request, until, node_id, known)

    try:
        if handle is not None:
            return ask(PEERS_REQUEST | {"handle": handle}, deadline)
        # Titles are a courtesy. Reading them can be slow and can push a large roster over
        # the frame limit, so keep time to ask again without them.
        try:
            titled = PEERS_REQUEST | {"include_title": True}
            return ask(titled, deadline - UNTITLED_RETRY_SECONDS)
        except UnknownDeliveryError:
            return ask(PEERS_REQUEST, deadline)
    except UnknownDeliveryError:
        # Reading a roster sends nothing, so silence here never means "may have arrived".
        return [], False


def _ask_roster(
    address: str,
    request: dict[str, object],
    deadline: float,
    node_id: str | None,
    known: KnownBrokers | None,
) -> tuple[list[Target], bool]:
    """One roster read. UnknownDeliveryError means the broker did not answer this request."""
    retry_delay = PRE_EFFECT_RETRY_SECONDS
    at_capacity: ChatError | None = None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise UnknownDeliveryError("no time left to read the roster")

    def remember() -> None:
        if known is not None and node_id is not None:
            known.add(node_id)

    while True:
        try:
            raw = wire.request_tailnet(address, request, timeout=remaining)
        except UnknownDeliveryError:
            remember()  # it took the request and then went quiet
            if at_capacity is not None:
                raise at_capacity from None  # the last thing the broker did say
            raise
        except ChatError as error:
            if at_capacity is not None:
                raise at_capacity from None
            if isinstance(error.__cause__, ConnectionRefusedError):
                raise BrokerNotRunning(
                    "Cross Agent Chat is not running on the recipient's Mac; nothing was delivered"
                ) from error
            return [], False
        remember()
        if raw != BROKER_CAPACITY_REFUSAL:
            try:
                targets, understood = _targets_from_tailnet(address, raw, node_id)
            except ChatError:
                return [], False
            return targets, understood and raw.get("local_discovery") == "complete"
        # A broker at capacity refuses before reading a byte, so asking again is safe.
        at_capacity = ChatError(
            "recipient broker is at capacity; nothing was delivered; send again"
        )
        paused = wire._pre_effect_retry_pause(deadline, retry_delay)
        remaining = deadline - time.monotonic()
        if paused is None or remaining <= 0:
            raise at_capacity
        retry_delay = paused


class BrokerNotRunning(ChatError):
    """Nothing listens on that Mac's broker port."""


def _broker_is_reachable(address: str) -> bool:
    try:
        socket.create_connection((address, TAILNET_PORT), UNVERIFIED_NODE_SECONDS).close()
    except OSError:
        return False
    return True


def _remote_discovery(
    root: Path, *, identity: TailnetIdentity | None = None, unanswered: list[str] | None = None
) -> tuple[list[Target], bool]:
    """List peers on other Macs; ``unanswered`` collects the names of incomplete ones."""
    if identity is None:
        identity = tailnet.tailnet_identity()
    known = KnownBrokers(root)
    if identity is None:
        # Without Tailscale there is only this Mac. Stopped or failing, it hides the others.
        alone = tailnet.tailscale_is_absent() and not known.nodes()
        if not alone and unanswered is not None:
            unanswered.append("other Macs (Tailscale is not running)")
        return [], alone
    if not identity.peers:
        return [], True
    skippable = identity.unverified - known.nodes()
    absent: set[str] = set()
    targets: list[Target] = []
    deadline = time.monotonic() + REMOTE_DISCOVERY_TIMEOUT_SECONDS

    def node_targets(node_id: str, address: str) -> tuple[list[Target], bool]:
        if node_id in skippable and not _broker_is_reachable(address):
            raise BrokerNotRunning("nothing listens there")
        return _remote_node_targets(address, deadline, node_id=node_id, known=known)

    workers = ThreadPoolExecutor(max_workers=min(16, len(identity.peers)))
    futures = {
        workers.submit(node_targets, node_id, address): node_id
        for node_id, address in identity.peers.items()
    }
    pending = set(identity.peers)
    try:
        for future in as_completed(futures, timeout=max(0.0, deadline - time.monotonic())):
            try:
                discovered, node_complete = future.result()
            except BrokerNotRunning:
                absent.add(futures[future])
                continue
            except ChatError:
                # The reason only matters when sending to one exact handle.
                discovered, node_complete = [], False
            targets.extend(discovered)
            if node_complete:
                pending.discard(futures[future])
    except FuturesTimeoutError:
        pass
    finally:
        workers.shutdown(wait=False, cancel_futures=True)
    # Decided last and from the current record: a Mac that ever took a request, from any
    # session here, may only be restarting.
    pending -= absent - known.nodes()
    if unanswered is not None:
        unanswered.extend(
            sorted(identity.names.get(node, identity.peers[node]) for node in pending)
        )
    return targets, not pending


def _receiving_qualification(
    mode: str | None, mechanism: str | None
) -> tuple[bool | Literal["unknown"], bool | Literal["unknown"], ReplyDelivery]:
    """Derive parked-wake, active-turn-input and reply guidance from one basis.

    Everything keys on the observed ``(mode, mechanism)`` pair, never a provider
    version. An unqualified pair such as experimental ``direct_queue`` stays
    ``unknown``: queue acceptance says nothing about when the session can act.
    """
    owning_daemon = mode == "codex_daemon_input" and mechanism == "owning_daemon"
    acp_hosted = mode == "devin_acp_hosted" and mechanism in {
        "devin_acp_host",
        "devin_tool_boundary",
    }
    tool_boundary = mode == "devin_tool_boundary" and mechanism == "devin_tool_boundary"
    deferred = mode in {"codex_stop_bound", "devin_stop_or_prompt_bound"}
    if mode == "agy_acp_hosted" and mechanism == "agy_hook":
        return True, True, "while_idle"
    if mode == "grok_hook_bound" and mechanism == "grok_hook":
        return False, True, "next_turn"
    if mode == "agy_invocation_bound" and mechanism == "agy_hook":
        return False, True, "next_turn"
    if owning_daemon:
        return True, True, "while_idle"
    if acp_hosted:
        # The live CAC adapter submits a queued CAC message as a native
        # prompt while the engine idles. Active-turn input additionally needs
        # the session's observed root tool-boundary hook.
        return True, mechanism == "devin_tool_boundary", "while_idle"
    if tool_boundary:
        # The Devin tool hook can only inject after a tool call inside a turn
        # that is already running; it never wakes a parked conversation.
        return False, True, "next_turn"
    if deferred:
        return False, False, "next_turn"
    # Generic Claude/helper labels do not prove the current host's wake behavior or
    # the helper-to-original boundary, so wake stays unknown. Delivery is unchanged.
    return "unknown", "unknown", "unknown"


def destination_receiving(target: Target | None) -> dict[str, object]:
    """Describe observed routing, never receipt or unqualified wake/steer support.

    A Stop/prompt boundary cannot wake a parked session or inject into its active
    turn; queue and native mechanisms need host-specific proof before claiming
    either. A Devin route reports active-turn input only in ``devin_tool_boundary``
    mode, and parked wake only when a live CAC ACP adapter owns its engine. When the
    receiver negotiated its current restriction, ``current_boundary`` reports it and
    a hold narrows active-turn input accordingly.
    """
    mode = target.delivery_mode if target is not None else None
    mechanism = target.delivery_mechanism if target is not None else None
    parked_wake, qualified_input, _reply = _receiving_qualification(mode, mechanism)
    active_turn_input: bool | Literal["unknown", "limited"] = qualified_input
    boundary = target.current_boundary if target is not None else None
    if boundary in {"next_prompt_custom_subagent", "next_prompt_unobserved_launch"}:
        # The receiver holds every queued body until the root's next prompt; a tool
        # boundary cannot inject while it does.
        active_turn_input = False
    elif boundary == "root_tools_only" and qualified_input is True:
        # Only the documented root-only tools can deliver mid-turn; a child may
        # be running, so the qualified promise degrades rather than lies. A
        # restriction never upgrades a deferred or unknown route's promise.
        active_turn_input = "limited"
    result: dict[str, object] = {
        "mode": mode or "unknown",
        "mechanism": mechanism or "unknown",
        "parked_wake": parked_wake,
        "active_turn_input": active_turn_input,
        "delivery_observation": "not_observed",
    }
    if boundary is not None:
        result["current_boundary"] = boundary
    return result


def external_targets(root: Path, *, handle: str | None = None) -> list[Target]:
    return [
        Target(
            alias=item.alias,
            provider="external",
            device=item.device,
            project=item.name,
            generation=item.generation,
            session_key=item.key,
            remote=False,
            title=item.name,
        )
        for item in ExternalEndpointStore(root).endpoints()
        if item.available()
        and item.callback_ref is not None
        and (handle is None or item.key == handle)
    ]


def _local_endpoint_discovery(
    root: Path, *, handle: str | None = None, providers: Collection[str] = PEER_PROVIDERS
) -> tuple[list[Target], bool]:
    native, complete = _local_discovery(root, handle=handle, providers=providers)
    if "external" not in providers or (handle is not None and native):
        return native, complete
    try:
        return [*native, *external_targets(root, handle=handle)], complete
    except ChatError:
        return native, False


def _local_endpoint_targets(root: Path, *, handle: str | None = None) -> list[Target]:
    targets, complete = _local_endpoint_discovery(root, handle=handle)
    if handle is None and not complete:
        raise ChatError(
            "local peer discovery is incomplete; use an exact available recipient handle"
        )
    return targets


def _target_handle_token(root: Path, target: Target) -> str | None:
    """Mint the public endpoint token for one discovered target, or none.

    A remote peer is listed only when the local Tailscale read verified the stable
    node identity that presented it.
    """
    if target.remote:
        if target.tailnet_node_id is None:
            return None
        return remote_token(target.tailnet_node_id, target.session_key, target.generation)
    return local_token(root, target.session_key, target.generation)


def _devin_display_title(key: str) -> str:
    """Return a synthetic display title for Devin: a short digest of the session key.

    Devin exposes no provider title; the label is stable per session and is never
    used as authority.
    """

    return f"session {key[:CODEX_ALIAS_DIGEST_LENGTH]}"


def peer_title_metadata(items: list[dict[str, str]]) -> dict[str, object]:
    """Report whether title search covered every provider that exposes titles."""
    candidates = [
        item
        for item in items
        if item.get("provider") in {"codex", "external"}
        # An unaliased Claude session carries its name in the alias itself.
        or (item.get("provider") == "claude" and not item["alias"].startswith("claude@"))
    ]
    missing = sum(not item.get("title") for item in candidates)
    return {
        "status": "complete" if missing == 0 else "incomplete",
        "applicable": len(candidates),
        "missing": missing,
    }


def peers(
    root: Path, *, include_remote: bool = True, query: str | None = None
) -> dict[str, object]:
    """The roster a person or agent chooses a recipient from."""
    # A malformed query is refused before any probe or remote discovery runs.
    wanted = None if query is None else valid_name(query, "peer query").casefold()
    deadline = time.monotonic() + (
        REMOTE_DISCOVERY_TIMEOUT_SECONDS if include_remote else LOCAL_DISCOVERY_TIMEOUT_SECONDS
    )
    unanswered: list[str] = []
    remote_discovery = "not_requested"
    if include_remote:
        identity = tailnet.tailnet_identity()
        with ThreadPoolExecutor(max_workers=2) as workers:
            local = workers.submit(_local_discovery, root)
            remote = workers.submit(
                _remote_discovery, root, identity=identity, unanswered=unanswered
            )
            remote_found, remote_complete = remote.result()
            targets, local_complete = local.result()
        remote_discovery = "complete" if remote_complete else "incomplete"
        # Without a verified local StableNodeID this node cannot mint the source
        # reply token a remote send needs, so remote rows are unselectable.
        if identity is not None and identity.self_node_id is not None:
            targets = [*targets, *remote_found]
    else:
        targets, local_complete = _local_discovery(root)
    if not local_complete:
        unanswered[:0] = _unanswered_local(root, targets)
    try:
        targets = [*targets, *external_targets(root)]
        external_available = True
    except ChatError:
        # The optional external store cannot take down native discovery. An
        # authenticated external sender still refuses the corrupt state.
        external_available = local_complete = False
    items: list[dict[str, str]] = []
    for target in _sorted_with_titles(root, targets, deadline):
        token = _target_handle_token(root, target)
        if token is None:
            continue
        item = {**target.public(), "handle": token}
        if target.iterm_session_id and target.pane_title:
            item.update(iterm_session_id=target.iterm_session_id, pane_title=target.pane_title)
        if target.provider == "external":
            item["identity_assurance"] = "owner_enrolled_endpoint"
        items.append(item)
    # The full listing is produced first and only then narrowed, so a query never
    # changes what discovery probed.
    listed = [
        item
        for item in items
        if wanted is None
        or wanted in item["alias"].casefold()
        or wanted in item.get("title", "").casefold()
    ]
    result: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "peers": listed,
        "local_discovery": "complete" if local_complete else "incomplete",
        "remote_discovery": remote_discovery,
    }
    if query is not None:
        result["filter"] = {"query": query, "matched": len(listed), "of": len(items)}
        # A missing title can explain a zero match even when that row is hidden.
        result["title_metadata"] = peer_title_metadata(items)
    if unanswered:
        result["unanswered"] = unanswered
    if not external_available:
        result["external_discovery"] = "unavailable"
    return result


def _sorted_with_titles(root: Path, targets: list[Target], deadline: float) -> list[Target]:
    if len({target.session_key for target in targets}) != len(targets):
        raise ChatError("peer discovery returned duplicate handles")
    ordered = sorted(targets, key=lambda target: (target.alias.casefold(), target.session_key))
    return _with_session_titles(root, ordered, deadline)


def broker_roster(
    root: Path,
    *,
    handle: str | None,
    titles: bool,
    providers: Collection[str] = PEER_PROVIDERS,
) -> dict[str, object]:
    """This Mac's sessions as another Mac's broker reads them."""
    deadline = time.monotonic() + LOCAL_DISCOVERY_TIMEOUT_SECONDS
    targets, complete = _local_endpoint_discovery(root, handle=handle, providers=providers)
    if titles:
        targets = _sorted_with_titles(root, targets, deadline)
    rows: list[dict[str, str]] = []
    more: list[dict[str, str]] = []
    for target in targets:
        row = target.public()
        if not titles:
            row.pop("title", None)
        (rows if target.provider in FIRST_PROVIDERS else more).append(
            {**row, "generation": target.generation, "session_key": target.session_key}
        )
    return {
        "schema_version": SCHEMA_VERSION,
        "peers": rows,
        **({"more_peers": more} if more else {}),
        "local_discovery": "complete" if complete else "incomplete",
    }


def sender_readiness(
    root: Path, provider: str, parent_pid: int, thread_id: str | None
) -> dict[str, str]:
    """Report whether this MCP caller can pass the existing send identity gate."""
    try:
        parent = ownership.outbound_parent(root, provider, parent_pid, thread_id)
        source = parent or ownership.authenticate_mcp_sender(root, provider, parent_pid, thread_id)
    except ChatError as error:
        return {"status": "unavailable", "reason": str(error)}
    return sender_readiness_for_route(root, source)


def sender_readiness_for_route(root: Path, source: Route) -> dict[str, str]:
    """Check one already-authenticated source route without PID re-resolution."""

    # A Devin sender gets the same session label its roster row carries, so it can
    # tell itself apart among same-alias peers.
    label = (
        {"title": _devin_display_title(session_key(source.provider, source.session_id))}
        if source.provider == "devin"
        else {}
    )
    if not ownership._route_current(root, source):
        return {
            "status": "unavailable",
            "reason": "registered sender route is not current",
            **label,
        }
    try:
        response = wire.request_socket(
            wire.socket_path(root, source),
            {
                "schema_version": SCHEMA_VERSION,
                "operation": "health",
                "generation": source.generation,
            },
            timeout=HEALTH_TIMEOUT_SECONDS,
        )
    except ChatError:
        return {"status": "unavailable", "reason": "sender courier is unavailable", **label}
    if response.get("status") == "UNSUPPORTED" and response.get("generation") == source.generation:
        return {
            "status": "unavailable",
            "reason": (
                "this session is not listed as an addressable Claude agent "
                "(hidden or unsupported session kind)"
            ),
            **label,
        }
    if response.get("status") != "READY" or response.get("generation") != source.generation:
        return {"status": "unavailable", "reason": "sender courier is not ready", **label}
    alias = response.get("alias")
    return {
        "status": "ready",
        "provider": source.provider,
        "alias": alias if isinstance(alias, str) else source.alias,
        "handle": local_token(
            root, session_key(source.provider, source.session_id), source.generation
        ),
        **label,
    }


ReplyDelivery = Literal["while_idle", "next_turn", "unknown"]


# The caller asks before sending, so this bound adds at most this much before the send's own budget.
REPLY_DELIVERY_TIMEOUT_SECONDS: Final = 1.0


def reply_delivery(root: Path, source: ownership.SourceIdentity) -> ReplyDelivery:
    """Say how an answer sent to this authenticated source session reaches it.

    Owning-daemon routes get it while idle; Stop-bound Codex at the next turn
    boundary; Devin at the next tool boundary or prompt (while idle under a live CAC
    ACP adapter). Anything unqualified or unreachable is unknown, and a failing check
    never makes an accepted send look failed.
    """
    if isinstance(source, ExternalEndpoint):
        return "unknown"
    if source.provider == "claude":
        mode: str | None = "claude_native_cross_session"
        mechanism: str | None = "claude_native"
    elif source.provider == "devin":
        if devin.acp_host_observed(root, source):
            mode = "devin_acp_hosted"
            mechanism = "devin_acp_host"
        else:
            mode = "devin_stop_or_prompt_bound"
            mechanism = "devin_prompt_bound"
    else:
        mechanism = None
        try:
            response = wire.request_socket(
                wire.socket_path(root, source),
                {
                    "schema_version": SCHEMA_VERSION,
                    "operation": "health",
                    "generation": source.generation,
                    "include_delivery_mode": True,
                    "include_delivery_mechanism": True,
                    "include_owning_daemon": True,
                },
                timeout=REPLY_DELIVERY_TIMEOUT_SECONDS,
            )
        except (ChatError, OSError):
            return "unknown"
        raw = response.get("delivery_mode")
        ready = (
            response.get("status") == "READY" and response.get("generation") == source.generation
        )
        mode = raw if ready and isinstance(raw, str) else None
        raw_mechanism = response.get("delivery_mechanism")
        if (
            ready
            and isinstance(raw_mechanism, str)
            and raw_mechanism in couriers.DELIVERY_MECHANISMS
        ):
            mechanism = raw_mechanism
    # The same (mode, mechanism) qualification that grades destination
    # receiving grades this source's receive timing; an unqualified
    # direct-queue experimental mode is unknown, never "while_idle".
    _parked, _active, reply = _receiving_qualification(mode, mechanism)
    return reply
