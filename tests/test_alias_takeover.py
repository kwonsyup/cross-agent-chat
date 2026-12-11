"""A live session keeps its alias; a session that lost its route re-registers."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

import pytest

from cross_agent_chat import cli, runtime
from cross_agent_chat.core import (
    AliasInUse,
    ChatError,
    Inbox,
    Registry,
    Route,
    authenticate_sender,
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


def _drain_input(
    monkeypatch: pytest.MonkeyPatch, session: str, cwd: Path, **fields: object
) -> None:
    def hook_input(event: str) -> dict[str, object]:
        return {"session_id": session, "cwd": str(cwd), "hook_event_name": event, **fields}

    monkeypatch.setattr(runtime, "hook_input", hook_input)


def test_a_session_that_lost_its_route_re_registers_on_its_next_hook(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    registration: Path,
) -> None:
    root = registration
    registry = Registry(root)
    # A worker took the session's alias, exited, and left the binding offline.
    worker = route(tmp_path, "codex", dead_pid())
    registry.upsert(worker)
    registry.compact_dead()
    Inbox(root, worker).put(str(uuid4()), "synthetic queued note", offline=True)
    monkeypatch.setenv("CAC_ALIAS", ALIAS)
    session = str(uuid4())
    _drain_input(monkeypatch, session, tmp_path)
    monkeypatch.setattr(runtime, "_installed_claude_device", lambda: "node")
    monkeypatch.setattr(runtime, "_native_claude_cwd", lambda session_id: str(tmp_path))
    with pytest.raises(ChatError, match="no CAC route; it re-registers on its next tool call"):
        authenticate_sender(registry.routes(), "claude", os.getpid(), None)

    runtime.drain_hook("claude", os.getpid(), str(root), "PostToolUse")

    healed = registry.bound_alias(ALIAS)
    assert healed is not None and (healed.provider, healed.session_id) == ("claude", session)
    assert authenticate_sender(registry.routes(), "claude", os.getpid(), None) == healed
    # Draining continued: the note queued while the session was unreachable arrives.
    output = json.loads(capsys.readouterr().out)
    assert "synthetic queued note" in output["hookSpecificOutput"]["additionalContext"]


def test_re_registration_is_bounded_and_never_fails_the_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registration: Path
) -> None:
    root = registration
    session = str(uuid4())
    _drain_input(monkeypatch, session, tmp_path)
    monkeypatch.setattr(runtime, "_native_claude_cwd", lambda session_id: str(tmp_path))
    attempts: list[int] = []

    def unknown_device() -> str | None:
        attempts.append(1)
        return None

    monkeypatch.setattr(runtime, "_installed_claude_device", unknown_device)
    runtime.drain_hook("claude", os.getpid(), str(root), "PostToolUse")
    runtime.drain_hook("claude", os.getpid(), str(root), "UserPromptSubmit")
    assert attempts == [1]  # one attempt per interval, not one per tool call
    assert Registry(root).routes() == []

    def broken() -> str:
        raise ChatError("synthetic failure")

    monkeypatch.setattr(runtime, "_installed_claude_device", broken)
    monkeypatch.setattr(runtime, "SELF_HEAL_INTERVAL_SECONDS", 0.0)
    runtime.drain_hook("claude", os.getpid(), str(root), "PostToolUse")
    assert Registry(root).routes() == []


def test_re_registration_keeps_child_session_exclusions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registration: Path
) -> None:
    root = registration
    monkeypatch.setattr(runtime, "_installed_claude_device", lambda: "node")
    monkeypatch.setattr(runtime, "_native_claude_cwd", lambda session_id: str(tmp_path))
    # A subagent's hook carries agent_id; a nested CLI sits under a registered parent.
    _drain_input(monkeypatch, str(uuid4()), tmp_path, agent_id="synthetic-agent")
    runtime.drain_hook("claude", os.getpid(), str(root), "PostToolUse")
    assert Registry(root).routes() == []
    parent = route(tmp_path, "claude", os.getpid(), alias=None)
    Registry(root).upsert(parent)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        _drain_input(monkeypatch, str(uuid4()), tmp_path)
        runtime.drain_hook("claude", child.pid, str(root), "PostToolUse")
    finally:
        child.kill()
        child.wait()
    assert Registry(root).routes() == [parent]


def test_codex_drain_does_not_re_register(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registration: Path
) -> None:
    root = registration
    _drain_input(monkeypatch, str(uuid4()), tmp_path)
    monkeypatch.setattr(runtime, "_installed_claude_device", lambda: pytest.fail("re-registered"))
    runtime.drain_hook("codex", os.getpid(), str(root), "PostToolUse")
    assert Registry(root).routes() == []
