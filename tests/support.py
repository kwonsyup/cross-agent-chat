"""Shorthands the tests share; the product itself never needs them."""

from __future__ import annotations

from pathlib import Path

from cross_agent_chat import roster
from cross_agent_chat.core import Route, session_key
from cross_agent_chat.intents import IntentStore


def local_target(
    root: Path, route: Route, *, timeout: float = roster.HEALTH_TIMEOUT_SECONDS
) -> roster.Target | None:
    target = roster._local_target_probe(root, route, timeout=timeout)
    return target if isinstance(target, roster.Target) else None


def remote_targets(root: Path) -> list[roster.Target]:
    return roster._remote_discovery(root)[0]


def begin(
    store: IntentStore,
    source: Route,
    target: Route,
    *,
    source_alias: str,
    payload_digest: str,
    event_id: str | None = None,
) -> str:
    return store.begin_identity(
        source_key=session_key(source.provider, source.session_id),
        source_generation=source.generation,
        source_alias=source_alias,
        target_key=session_key(target.provider, target.session_id),
        target_generation=target.generation,
        payload_digest=payload_digest,
        event_id=event_id,
    )
