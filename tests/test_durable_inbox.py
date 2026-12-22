"""Exercise durable mailbox custody at registration, MCP, and hook boundaries."""

from __future__ import annotations

import json
import os
import pwd
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Never, cast
from uuid import uuid4

import pytest

from cross_agent_chat import (
    claude_runtime,
    cli,
    core,
    couriers,
    envelope,
    hook_io,
    ownership,
    receiving,
    registration,
    roster,
    sending,
    tailnet,
    wire,
)
from cross_agent_chat.claude_runtime import ClaudeAgentUnlisted
from cross_agent_chat.core import ChatError, Inbox, Registry, Route, session_key
from cross_agent_chat.recipient import local_token, remote_token
from cross_agent_chat.transport import remote_envelope


def route(path: Path, provider: str, alias: str | None, pid: int | None = None) -> Route:
    return Route.create(
        provider=provider,
        session_id=str(uuid4()),
        device="node",
        cwd=str(path),
        pid=os.getpid() if pid is None else pid,
        alias=alias,
    )


def test_offline_alias_rebind_fences_old_token_and_drain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    reg = Registry(root)
    old = route(tmp_path, "codex", "Reader", 900001)
    sender = route(tmp_path, "codex", None)
    reg.upsert(old)
    reg.upsert(sender)
    reg.remove(old.provider, old.session_id, old.pid, generation=old.generation)
    receipt = sending.send(root, sender, "reader", "first")
    assert receipt["status"] == "TRANSPORT_ACCEPTED" and receipt["queued"]
    new = route(tmp_path, "codex", "READER")
    reg.upsert(new)
    assert reg.bound_alias("Reader") == new
    assert reg.routes() == [sender, new]
    assert all("logical_alias" not in row for row in json.loads(reg.path.read_bytes()))
    with pytest.raises(ChatError, match="rebound"):
        Inbox(root, old).drain(lambda rows: pytest.fail("old generation drained"))
    with pytest.raises(ChatError, match="recipient is unavailable"):
        sending.send(
            root,
            sender,
            local_token(root, session_key("codex", old.session_id), old.generation),
            "stale",
        )
    inbox = Inbox(root, new)
    assert inbox.path == root / "inbox/reader.jsonl"
    messages = inbox.peek()
    assert messages[0]["event_id"] == receipt["event_id"]
    assert messages[0]["message"].endswith("first")
    reg.remove(old.provider, old.session_id, old.pid, generation=old.generation)
    assert reg.current(new)
    monkeypatch.setattr(hook_io, "_process_consumer_kind", lambda pid: "interactive")
    assert hook_io.emit_inbox_hook(root, new, "SessionStart")
    assert not inbox.peek()


def test_atomic_retry_ttl_and_concurrent_writers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    owner = route(tmp_path, "codex", None)
    Registry(root).upsert(owner)
    inbox = Inbox(root, owner)
    events = [str(uuid4()) for _ in range(9)]
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda e: inbox.put(e, e + "-message"), events * 2))
    assert {row["event_id"] for row in inbox.peek()} == set(events)
    assert inbox.path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(BrokenPipeError):
        inbox.drain(lambda rows: (_ for _ in ()).throw(BrokenPipeError()))
    assert len(inbox.peek()) == 9
    event = inbox.peek()[0]["event_id"]
    real_replace = os.replace

    def interrupt(src: Path, dest: Path) -> None:
        if dest == inbox.path:
            raise OSError("interrupted publication")
        real_replace(src, dest)

    with monkeypatch.context() as m:
        m.setattr(os, "replace", interrupt)
        with pytest.raises(OSError):
            inbox.acknowledge([event])
    assert len(inbox.peek()) == 9
    assert inbox.drain(lambda rows: None)
    inbox.put(event, event + "-message")
    assert len(inbox.peek()) == 8
    assert event + "-message" not in inbox.path.read_text()
    with pytest.raises(ChatError, match="conflicts"):
        inbox.put(event, "other")
    unread = inbox.peek()[0]
    later = time.time() + Inbox.ttl_seconds + 1
    monkeypatch.setattr(time, "time", lambda: later)
    assert not inbox.peek()
    # The text is gone, but status can still say nobody read it.
    assert unread["message"] not in inbox.path.read_text()
    assert inbox.inspect(unread["event_id"])["event_state"] == "expired"


def test_child_chat_send_and_return_to_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "state"
    parent = route(tmp_path, "claude", "editor")
    peer = route(tmp_path, "codex", "reader")
    reg = Registry(root)
    reg.upsert(parent)
    reg.upsert(peer)
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")
    child_pid = 700001
    monkeypatch.setattr(os, "getppid", lambda: child_pid)
    monkeypatch.setattr(
        core,
        "process_facts",
        lambda pid: SimpleNamespace(ppid=parent.pid) if pid == child_pid else None,
    )
    child = route(tmp_path, "claude", None, child_pid)
    monkeypatch.setenv("CAC_ALIAS", "editor")
    monkeypatch.setattr(hook_io, "_devin_hook_invocation", lambda pid: False)
    monkeypatch.setattr(
        hook_io, "hook_input", lambda _: {"session_id": child.session_id, "cwd": child.cwd}
    )
    # The inventory lists the child just like its parent in this native CLI.
    monkeypatch.setattr(claude_runtime, "exact_agent", lambda *args: {"name": "listed"})
    assert registration.register("claude", "node", child_pid, str(root)) is None
    assert reg.bound_alias("editor") == parent
    assert not any(item.pid == child_pid for item in reg.routes())
    # Pre-upgrade children may already have their own live route. The caller's
    # PID must still be excluded when selecting the Reply handle.
    reg.upsert(child)
    monkeypatch.setattr(Route, "process_is_live", lambda self: True)
    monkeypatch.setattr(roster, "_remote_discovery", lambda *_a, **kw: ([], True))
    monkeypatch.setattr(claude_runtime, "claude_agents", lambda *_args, **_kwargs: [])
    # Hook-only routes have no open socket. MCP + transport + registry +
    # disk custody + both provider hooks otherwise run normally.
    result = cli._mcp_call_tool(
        "claude",
        root,
        {"name": "chat_send", "arguments": {"to": "reader", "message": "question"}},
    )
    receipt = json.loads(cast(list[dict[str, str]], result["content"])[0]["text"])
    assert receipt["reply_to"] == "editor"
    registration.unregister("claude", child_pid, str(root))
    assert reg.current(parent) and not reg.current(child)
    query = Inbox(root, peer).peek()[0]
    assert query["event_id"] == receipt["event_id"]
    assert "Durable local reply_to: editor" in query["message"]
    assert "child session" in query["message"]
    reply_handle = next(
        line.removeprefix("Reply via CAC to handle: ")
        for line in query["message"].splitlines()
        if line.startswith("Reply via CAC to handle: ")
    )
    assert reply_handle == local_token(
        root, session_key("claude", parent.session_id), parent.generation
    )
    # Exact-handle discovery requires the parent's generation to answer health.
    # Its accept socket remains unavailable so the real hook inbox takes custody.
    original_request = wire.request_socket

    def request(path: Path, message: dict[str, object], *, timeout: float) -> dict[str, object]:
        if path == wire.socket_path(root, parent) and message["operation"] == "health":
            return {
                "schema_version": 1,
                "status": "READY",
                "generation": parent.generation,
                "alias": "editor",
            }
        return original_request(path, message, timeout=timeout)

    monkeypatch.setattr(wire, "request_socket", request)
    monkeypatch.setattr(os, "getppid", lambda: peer.pid)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    result = cli._mcp_call_tool(
        "codex",
        root,
        {
            "name": "chat_send",
            "_meta": {"threadId": peer.session_id},
            "arguments": {"to": reply_handle, "message": "answer"},
        },
    )
    reply = json.loads(cast(list[dict[str, str]], result["content"])[0]["text"])
    assert hook_io.emit_inbox_hook(root, parent, "PostToolUse")
    output = json.loads(capsys.readouterr().out)
    text = output["hookSpecificOutput"]["additionalContext"]
    assert reply["event_id"] in text and text.endswith("answer")
    assert not Inbox(root, parent).peek()
    monkeypatch.setattr(core, "process_facts", lambda pid: None)
    monkeypatch.setenv("CAC_ALIAS", "editor")
    assert ownership.outbound_parent(root, "claude", child_pid, None) is None


def test_unmarked_mcp_server_requires_installed_native_child_and_strict_ancestor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    parent = route(tmp_path, "claude", "example-parent")
    Registry(root).upsert(parent)
    child, shell = 700001, 700002
    ancestry = {child: shell, shell: parent.pid}
    monkeypatch.setattr(
        core, "process_facts", lambda pid: SimpleNamespace(ppid=ancestry.get(pid, 1))
    )
    monkeypatch.setattr(claude_runtime, "exact_agent", lambda *_: {"name": "listed"})
    # The parent still runs an older version. The child's image must be the
    # one installed by the account; HOME, PATH and CAC_ALIAS do not attest it.
    release = tmp_path / ".local/share/claude/versions/2.1.999"
    release.parent.mkdir(parents=True)
    release.touch()
    stable = tmp_path / ".local/bin/claude"
    stable.parent.mkdir(parents=True)
    stable.symlink_to(release)
    monkeypatch.setattr(pwd, "getpwuid", lambda _: SimpleNamespace(pw_dir=str(tmp_path)))
    monkeypatch.setattr(
        ownership, "_hook_invoker_binary", lambda pid: release if pid == child else Path("/bin/sh")
    )
    st = release.stat()
    monkeypatch.setattr(ownership, "_owner_image_vnode", lambda _: (st.st_dev, st.st_ino))
    assert ownership.outbound_parent(root, "claude", child, None) == parent
    assert ownership.outbound_parent(root, "claude", shell, None) is None
    assert ownership.outbound_parent(root, "claude", parent.pid, None) is None
    monkeypatch.setattr(ownership, "_owner_image_vnode", lambda _: (st.st_dev, st.st_ino + 1))
    assert ownership.outbound_parent(root, "claude", child, None) is None


def test_child_requires_an_unambiguous_addressable_ancestor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    parent = route(tmp_path, "claude", "example-parent", 110)
    grandparent = route(tmp_path, "claude", "example-grandparent", 105)
    registry = Registry(root)
    registry.upsert(parent)
    registry.upsert(grandparent)
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")
    monkeypatch.setattr(Route, "process_is_live", lambda self: True)
    ancestry = {120: 115, 115: parent.pid, parent.pid: grandparent.pid}
    monkeypatch.setattr(
        core, "process_facts", lambda pid: SimpleNamespace(ppid=ancestry.get(pid, 1))
    )
    monkeypatch.setattr(claude_runtime, "exact_agent", lambda *_: {"name": "listed"})
    with pytest.raises(ChatError, match="ambiguous"):
        ownership.outbound_parent(root, "claude", 120, None)

    def unlisted(*_: object) -> Never:
        raise ClaudeAgentUnlisted("unlisted")

    monkeypatch.setattr(claude_runtime, "exact_agent", unlisted)
    with pytest.raises(ChatError, match="no addressable CAC parent"):
        ownership.outbound_parent(root, "claude", 120, None)


def test_remote_envelope_can_target_a_bound_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    owner = route(tmp_path, "codex", "reader")
    Registry(root).upsert(owner)
    peer = route(tmp_path, "claude", "editor")
    peer_token = remote_token(
        "nSender", session_key(peer.provider, peer.session_id), peer.generation
    )
    event = str(uuid4())
    message = envelope.wrapped_message("editor", peer_token, "question", event, owner.provider)
    target = roster.Target(
        alias="reader",
        provider="codex",
        device=owner.device,
        project=owner.project,
        generation=owner.generation,
        session_key=session_key(owner.provider, owner.session_id),
        remote=False,
        session_id=owner.session_id,
        cwd=owner.cwd,
        pid=owner.pid,
    )
    monkeypatch.setattr(roster, "local_targets", lambda *args, **kw: [target])
    monkeypatch.setattr(
        tailnet, "tailnet_identity", lambda: SimpleNamespace(peers={"nSender": "100.64.0.2"})
    )

    def authorize(addr: str, request: dict[str, object], **kwargs: object) -> dict[str, object]:
        expected = {key: value for key, value in request.items() if key != "operation"}
        assert expected["source_alias"] == "editor" and expected["target_key"] == target.session_key
        return {**expected, "status": "AUTHORIZED"}

    def accept(path: Path, request: dict[str, object], **kwargs: object) -> dict[str, object]:
        assert request["message"] == message and request["generation"] == owner.generation
        return {
            "schema_version": 1,
            "to": "reader",
            "event_id": event,
            "provider": "codex",
            "status": "TRANSPORT_ACCEPTED",
        }

    monkeypatch.setattr(wire, "request_tailnet", authorize)
    monkeypatch.setattr(wire, "request_socket", accept)
    received = receiving.receive_remote(
        root,
        remote_envelope(
            event_id=event,
            source_alias="editor",
            source_generation=peer.generation,
            target_alias="reader",
            generation=owner.generation,
            message=message,
        ),
        "100.64.0.2",
    )
    assert received["status"] == "TRANSPORT_ACCEPTED" and received["event_id"] == event


def test_registration_flag_overrides_environment_without_stealing_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "state"
    monkeypatch.setenv("CAC_ALIAS", "shell")
    monkeypatch.setattr(hook_io, "_devin_hook_invocation", lambda pid: False)
    monkeypatch.setattr(couriers, "_spawn_courier", lambda *args: None)
    monkeypatch.setattr(ownership, "_owner_anchor_document", lambda *args: None)
    monkeypatch.setattr(ownership, "recipient_owner_identity", lambda *args: ("a" * 64, tmp_path))

    def start(*_: object) -> dict[str, str]:
        return {"session_id": str(uuid4()), "cwd": str(tmp_path)}

    monkeypatch.setattr(hook_io, "hook_input", start)

    def run(*options: str) -> None:
        assert (
            cli.main(
                [
                    "_register",
                    "--provider",
                    "claude",
                    "--device",
                    "node",
                    "--state-root",
                    str(root),
                    "--pid",
                    str(os.getpid()),
                    *options,
                ]
            )
            == 0
        )

    run("--alias", "desk")
    desk = Registry(root).bound_alias("desk")
    assert desk is not None
    assert Inbox(root, desk).path.exists()
    assert os.environ["CAC_ALIAS"] == "shell"
    run()
    parent = Registry(root).bound_alias("shell")
    assert parent is not None

    def hidden(*args: object) -> Never:
        raise ClaudeAgentUnlisted("unlisted")

    monkeypatch.setattr(claude_runtime, "exact_agent", hidden)
    monkeypatch.setattr(claude_runtime, "session_of_process", lambda _pid: None)
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")
    run()
    assert Registry(root).bound_alias("shell") == parent

    # /resume runs this hook before Claude's listing shows the resumed session. Claude
    # still lists the process itself, so the session keeps its alias.
    resumed = str(uuid4())
    monkeypatch.setattr(
        hook_io,
        "hook_input",
        lambda _: {"session_id": resumed, "cwd": str(tmp_path), "source": "resume"},
    )
    monkeypatch.setattr(claude_runtime, "session_of_process", lambda _pid: {"name": "listed"})
    run()
    rebound = Registry(root).bound_alias("shell")
    assert rebound is not None and rebound.session_id == resumed


def test_a_child_process_does_not_inherit_its_live_parents_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess
    import sys

    root = tmp_path / "state"
    Registry(root).upsert(route(tmp_path, "claude", "reviewer", pid=os.getpid()))
    monkeypatch.setenv("CAC_ALIAS", "reviewer")
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        # A worker this session started (e.g. `codex exec`) registers without the alias.
        assert ownership._environment_alias(root, child.pid) is None
        # The owner itself keeps it; no other live process takes it, related or not.
        assert ownership._environment_alias(root, os.getpid()) == "reviewer"
        assert ownership._environment_alias(root, os.getppid()) is None
    finally:
        child.kill()
        child.wait()
    monkeypatch.delenv("CAC_ALIAS")
    assert ownership._environment_alias(root, os.getpid()) is None
