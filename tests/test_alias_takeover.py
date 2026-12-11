"""A live session keeps its alias; only a gone holder gives it up."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from cross_agent_chat import cli, runtime
from cross_agent_chat.core import (
    AliasInUse,
    ChatError,
    Registry,
    Route,
    authenticate_sender,
    process_birth,
    process_facts,
)

ALIAS = "synthetic-pane-alias"


def route(path: Path, provider: str, pid: int, alias: str | None = ALIAS) -> Route:
    return Route.create(
        provider=provider,
        session_id=str(uuid4()),
        device="node",
        cwd=str(path),
        pid=pid,
        alias=alias,
    )


def dead_pid() -> int:
    finished = subprocess.Popen([sys.executable, "-c", "pass"])
    finished.wait()
    return finished.pid


@pytest.fixture
def detached_pid() -> Iterator[int]:
    """A live process re-parented to launchd, like a background-launched worker."""
    launcher = subprocess.run(
        [
            sys.executable,
            "-c",
            "import subprocess, sys; p = subprocess.Popen([sys.executable, '-c', "
            "'import time; time.sleep(60)'], start_new_session=True, "
            "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); print(p.pid)",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    pid = int(launcher.stdout)
    try:
        yield pid
    finally:
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


@pytest.fixture
def registration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv("CLAUDE_CODE_CHILD_SESSION", raising=False)
    monkeypatch.delenv("CLAUDE_CODE_TEAM_NAME", raising=False)
    monkeypatch.setattr(runtime, "_devin_hook_invocation", lambda pid: False)
    monkeypatch.setattr(runtime, "_spawn_courier", lambda *args: None)
    monkeypatch.setattr(runtime, "_owner_anchor_document", lambda *args: None)
    monkeypatch.setattr(runtime, "recipient_owner_identity", lambda *args: ("a" * 64, tmp_path))
    return tmp_path / "state"


def test_a_detached_worker_does_not_take_a_live_sessions_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, detached_pid: int
) -> None:
    # The incident: a Claude session's `codex` review worker, re-parented away
    # from the session, inherited CAC_ALIAS and replaced the session's route.
    root = tmp_path / "state"
    Registry(root).upsert(route(tmp_path, "claude", os.getpid()))
    monkeypatch.setenv("CAC_ALIAS", ALIAS)
    assert process_facts(detached_pid) is not None
    assert runtime._environment_alias(root, detached_pid) is None
    # Neither may any other live process, ancestor or not.
    assert runtime._environment_alias(root, os.getppid()) is None
    # The holder itself keeps it.
    assert runtime._environment_alias(root, os.getpid()) == ALIAS


def test_a_restarted_session_reclaims_its_alias_from_a_gone_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    registry = Registry(root)
    registry.upsert(route(tmp_path, "codex", dead_pid()))
    monkeypatch.setenv("CAC_ALIAS", ALIAS)
    assert runtime._environment_alias(root, os.getpid()) == ALIAS
    registry.compact_dead()  # the binding is now offline, not removed
    assert registry.bound_alias(ALIAS) is not None
    assert runtime._environment_alias(root, os.getpid()) == ALIAS


def test_the_routes_lock_refuses_any_live_holders_alias(tmp_path: Path, detached_pid: int) -> None:
    registry = Registry(tmp_path)
    holder = route(tmp_path, "claude", os.getpid())
    registry.upsert(holder)
    # A SessionStart registration (not only a lazy hook) and another provider.
    with pytest.raises(AliasInUse):
        registry.upsert_or_reuse_live_owner(route(tmp_path, "codex", detached_pid))
    with pytest.raises(AliasInUse):
        registry.upsert_or_reuse_live_owner(route(tmp_path, "claude", detached_pid))
    assert registry.bound_alias(ALIAS) == holder
    # The holder's own new session (Claude /clear keeps the process) still binds it.
    cleared = route(tmp_path, "claude", os.getpid())
    assert registry.upsert_or_reuse_live_owner(cleared) == cleared
    assert registry.bound_alias(ALIAS) == cleared


def test_registration_racing_a_live_holder_registers_without_the_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registration: Path, detached_pid: int
) -> None:
    root = registration
    holder = route(tmp_path, "codex", os.getpid())
    Registry(root).upsert(holder)
    monkeypatch.setenv("CAC_ALIAS", ALIAS)
    # The environment check ran before the holder published its route.
    monkeypatch.setattr(runtime, "_environment_alias", lambda root, pid: ALIAS)
    session = str(uuid4())
    monkeypatch.setattr(
        runtime,
        "hook_input",
        lambda event: {"session_id": session, "cwd": str(tmp_path), "hook_event_name": event},
    )
    command = ["_register", "--provider", "claude", "--device", "node"]
    assert cli.main([*command, "--state-root", str(root), "--pid", str(detached_pid)]) == 0
    assert Registry(root).bound_alias(ALIAS) == holder
    registered = [r for r in Registry(root).routes() if r.session_id == session]
    assert len(registered) == 1 and registered[0].logical_alias is None


def test_a_sender_without_a_route_is_told_how_to_recover() -> None:
    with pytest.raises(
        ChatError,
        match=r"^exact Claude sender is unavailable: this session has no CAC route; "
        r"restart it with claude --resume$",
    ):
        authenticate_sender([], "claude", os.getpid(), None)


def test_a_zombie_holder_gives_up_its_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        deadline = time.monotonic() + 10
        while process_birth(exited.pid) is not None and time.monotonic() < deadline:
            time.sleep(0.02)
        os.kill(exited.pid, 0)  # unreaped: kill(pid, 0) still answers
        holder = route(tmp_path, "codex", exited.pid)
        Registry(root).upsert(holder)
        assert not holder.process_is_live()
        monkeypatch.setenv("CAC_ALIAS", ALIAS)
        assert runtime._environment_alias(root, os.getpid()) == ALIAS
        assert Registry(root).compact_dead() == []
    finally:
        exited.wait()


def test_a_recycled_pid_does_not_keep_an_alias(tmp_path: Path) -> None:
    registry = Registry(tmp_path)
    birth = process_birth(os.getpid())
    assert birth is not None
    holder = route(tmp_path, "codex", os.getpid()).stamped()
    assert holder.process_start == birth
    registry.upsert(holder)
    stored = registry.bound_alias(ALIAS)
    assert stored is not None and stored.process_start == birth and stored.process_is_live()
    # The same pid with another birth time is another process.
    recycled = Route.create(
        provider="codex", session_id=str(uuid4()), device="node", cwd=str(tmp_path), pid=os.getpid()
    )
    recycled = replace(recycled, process_start=(birth[0] - 1, birth[1]))
    assert not recycled.process_is_live()
    # A route registered before 0.6.6 has no birth time and keeps the old rule.
    assert replace(recycled, process_start=None).process_is_live()


def test_a_stale_binding_on_a_recycled_pid_is_reclaimed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, detached_pid: int
) -> None:
    root = tmp_path / "state"
    birth = process_birth(detached_pid)
    assert birth is not None
    stale = replace(route(tmp_path, "codex", detached_pid), process_start=(birth[0] - 1, 0))
    Registry(root).upsert(stale)
    monkeypatch.setenv("CAC_ALIAS", ALIAS)
    assert runtime._environment_alias(root, os.getpid()) == ALIAS
    claimant = route(tmp_path, "claude", os.getpid())
    assert Registry(root).upsert_or_reuse_live_owner(claimant) == claimant


def test_a_plain_upsert_refuses_a_live_holders_alias(tmp_path: Path, detached_pid: int) -> None:
    registry = Registry(tmp_path)
    holder = route(tmp_path, "claude", os.getpid())
    registry.upsert(holder)
    with pytest.raises(AliasInUse):
        registry.upsert(route(tmp_path, "codex", detached_pid))
    assert registry.bound_alias(ALIAS) == holder


def test_courier_recovery_does_not_take_an_alias_claimed_meanwhile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registration: Path, detached_pid: int
) -> None:
    root = registration
    session = str(uuid4())

    def register() -> Route:
        return runtime.register_route(
            "codex", "node", os.getpid(), root, session, str(tmp_path), ALIAS
        )

    first = register()
    holder = route(tmp_path, "codex", detached_pid)

    def courier_gone(*args: object, **kwargs: object) -> dict[str, object]:
        # While the old courier is probed, the session's route goes away and a
        # live worker binds the now-free alias.
        Registry(root).remove("codex", session, os.getpid())
        Registry(root).upsert(holder)
        raise ChatError("synthetic missing courier socket")

    monkeypatch.setattr(runtime, "request_socket", courier_gone)
    with pytest.raises(AliasInUse):
        register()
    assert Registry(root).bound_alias(ALIAS) == holder
    assert first.logical_alias == ALIAS
