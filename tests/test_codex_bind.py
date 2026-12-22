"""A launcher selects the original for its own native TUI on a shared daemon."""

from __future__ import annotations

import os
import socket
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import pytest

from cross_agent_chat import (
    cli,
    codex_daemon,
    core,
    couriers,
    hook_io,
    iterm2_bridge,
    ownership,
    registration,
    wire,
)
from cross_agent_chat.core import ChatError, CodexClient, Inbox, ProcessFacts, Registry, Route

# The launch fixture replaces it.
READ_LAUNCH_THREAD = codex_daemon.read_launch_thread


@dataclass
class Launch:
    root: Path
    binary: Path
    arg_binary: Path
    sockets: dict[int, Path]
    births: dict[int, ProcessFacts]

    def select(self, pid: int, thread: str) -> None:
        core.atomic_bytes(self.sockets[pid].with_name("cac-selection"), (thread + "\n").encode())

    def bind(self, thread: str, pid: int = 41) -> Route:
        return registration.bind_codex_client(self.root, "device", thread, pid)

    def ordinary(self, thread: str, alias: str | None = None, *, shared: bool = True) -> Route:
        return registration.register_route(
            "codex",
            "device",
            os.getpid(),
            self.root,
            thread,
            str(self.root.parent),
            alias,
            shared_hook=shared,
        )


@pytest.fixture
def launch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Launch]:
    installed = tmp_path / "standalone location" / "release" / "bin"
    installed.mkdir(parents=True)
    binary = installed / "codex"
    binary.touch()
    current = installed.parent.parent / "current"
    current.symlink_to(installed.parent)
    state = Launch(tmp_path / "state", binary, current / "bin" / "codex", {}, {})
    monkeypatch.setenv("CAC_ALIAS", "inbox")
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "profile"))
    monkeypatch.setattr(core, "process_facts", state.births.get)
    monkeypatch.setattr(core, "process_facts", state.births.get)
    monkeypatch.setattr(os, "getsid", lambda pid: 1)
    monkeypatch.setattr(
        ownership,
        "_darwin_process_argv",
        lambda pid: [str(state.arg_binary), "--remote", "unix://" + str(state.sockets[pid])],
    )
    monkeypatch.setattr(
        codex_daemon,
        "read_launch_thread",
        lambda profile, tid, client: (os.getpid(), str(tmp_path)),
    )
    monkeypatch.setattr(ownership, "recipient_owner_identity", lambda *args: ("a" * 64, binary))
    monkeypatch.setattr(
        ownership, "_owner_image_vnode", lambda pid: (binary.stat().st_dev, binary.stat().st_ino)
    )
    monkeypatch.setattr(ownership, "_owner_anchor_document", lambda *args: None)
    monkeypatch.setattr(couriers, "_spawn_courier", lambda *args: None)
    monkeypatch.setattr(couriers, "_handover_anchored_route", lambda root, r: r)
    monkeypatch.setattr(
        wire,
        "request_socket",
        lambda path, req, timeout: {
            "schema_version": 1,
            "status": "BOOTSTRAPPED",
            "generation": req["generation"],
        },
    )
    monkeypatch.setattr(iterm2_bridge, "register_pane", lambda *args: None)
    with TemporaryDirectory(dir="/tmp") as short:
        for pid in (41, 42):
            d = Path(short) / str(pid)
            d.mkdir(mode=0o700)
            endpoint = d / "launch.sock"
            with socket.socket(socket.AF_UNIX) as sock:
                sock.bind(str(endpoint))
            state.sockets[pid] = endpoint
            state.births[pid] = ProcessFacts(os.getppid(), 1000, pid)
        yield state


def test_repeat_resume_and_late_shared_hook(
    launch: Launch, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = str(uuid4())
    launch.select(41, tid)
    ordinary = launch.ordinary(tid)
    first = launch.bind(tid)
    assert first.generation != ordinary.generation
    assert launch.bind(tid) == first
    monkeypatch.setattr(hook_io, "hook_input", lambda event: {"session_id": tid, "cwd": first.cwd})
    monkeypatch.setattr(codex_daemon, "is_profile_daemon", lambda profile, pid: True)
    monkeypatch.setenv("CAC_ALIAS", "creator")
    monkeypatch.setattr(iterm2_bridge, "register_pane", lambda *a: pytest.fail("creator pane"))
    assert registration.register("codex", "device", os.getpid(), str(launch.root)) == first
    registration.unregister("codex", os.getpid(), str(launch.root))
    assert Registry(launch.root).routes() == [first]
    launch.births.clear()
    assert registration.register("codex", "device", os.getpid(), str(launch.root)) is None


def test_concurrent_clients_cannot_cross_claim(launch: Launch) -> None:
    first, second = str(uuid4()), str(uuid4())

    def publish(pid: int, tid: str, alias: str) -> Route:
        launch.select(pid, tid)
        return registration.register_route(
            "codex",
            "device",
            os.getpid(),
            launch.root,
            tid,
            str(launch.root.parent),
            alias,
            client=CodexClient(pid, 1000, pid, str(launch.sockets[pid]), os.getppid()),
        )

    with ThreadPoolExecutor(2) as pool:
        a = pool.submit(publish, 41, first, "first")
        b = pool.submit(publish, 42, second, "second")
        r1, r2 = a.result(), b.result()
    registry = Registry(launch.root)
    assert set(registry.routes()) == {r1, r2}
    launch.select(41, second)
    assert not r1.process_is_live()
    with pytest.raises(ChatError, match="live"):
        publish(41, second, "first")
    assert r2.process_is_live()
    assert registry.bound_alias("first") == r1
    with pytest.raises(ChatError, match="inbox generation"):
        Inbox(launch.root, r1).peek()
    Inbox(launch.root, r1).put(str(uuid4()), "offline", offline=True)
    third = str(uuid4())
    switched = publish(41, third, "first")
    assert switched.generation != r1.generation
    assert [x["message"] for x in Inbox(launch.root, switched).peek()] == ["offline"]
    with pytest.raises(ChatError, match="different alias"):
        publish(41, third, "third")


def test_replaced_pid_offline_reclaim_and_stale_hook_order(
    launch: Launch, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = str(uuid4())
    launch.select(41, tid)
    original = launch.bind(tid)
    launch.births[41] = ProcessFacts(os.getppid(), 2000, 41)
    assert not original.process_is_live()
    Registry(launch.root).compact_dead()
    monkeypatch.setenv("CAC_ALIAS", "second")
    launch.select(42, tid)
    current = launch.bind(tid, 42)
    assert launch.ordinary(tid) == current
    assert not Registry(launch.root).current(original)
    launch.births.pop(42)
    Registry(launch.root).compact_dead()
    with pytest.raises(registration.DetachedCodexClient):
        launch.ordinary(tid)


def test_unaliased_pending_or_unrelated_daemon_refuses_adoption(launch: Launch) -> None:
    tid = str(uuid4())
    original = launch.ordinary(tid)
    inbox = Inbox(launch.root, original)
    inbox.put(str(uuid4()), "before adoption")
    launch.select(41, tid)
    with pytest.raises(ChatError, match="must drain"):
        launch.bind(tid)
    assert inbox.drain(lambda rows: None)
    other = replace(original, pid=os.getppid())
    Registry(launch.root).upsert(other)
    with pytest.raises(ChatError, match="live session"):
        launch.bind(tid)
    assert Registry(launch.root).routes() == [other]


def test_binding_requires_exact_client_marker_and_native_tui(
    launch: Launch, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = str(uuid4())
    launch.select(41, str(uuid4()))
    with pytest.raises(ChatError, match="did not select"):
        launch.bind(tid)
    launch.select(41, tid)
    marker = launch.sockets[41].with_name("cac-selection")
    marker.chmod(0o644)
    with pytest.raises(ChatError, match="did not select"):
        launch.bind(tid)
    marker.chmod(0o600)
    valid = marker.with_name("other")
    marker.rename(valid)
    marker.symlink_to(valid)
    with pytest.raises(ChatError, match="did not select"):
        launch.bind(tid)
    with monkeypatch.context() as m:
        m.setattr(
            ownership,
            "_darwin_process_argv",
            lambda pid: ["codex", "exec", "--remote", "unix:///any"],
        )
        with pytest.raises(ChatError, match="remote TUI"):
            launch.bind(tid)
    launch.births[41] = ProcessFacts(1, 1000, 41)
    with pytest.raises(ChatError, match="sibling"):
        launch.bind(tid)


def test_orphaned_tui_with_lingering_socket_and_marker_is_offline(launch: Launch) -> None:
    tid = str(uuid4())
    launch.select(41, tid)
    route = launch.bind(tid)
    launch.births[41] = replace(launch.births[41], ppid=1)
    assert not route.process_is_live()
    assert launch.sockets[41].exists() and launch.sockets[41].with_name("cac-selection").exists()
    with pytest.raises(ChatError, match="inbox generation"):
        Inbox(launch.root, route).peek()
    Inbox(launch.root, route).put(str(uuid4()), "orphaned", offline=True)
    launch.select(42, tid)
    rebound = launch.bind(tid, 42)
    assert [m["message"] for m in Inbox(launch.root, rebound).peek()] == ["orphaned"]


def test_selection_fences_last_native_write(
    launch: Launch, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = str(uuid4())
    launch.select(41, tid)
    route = launch.bind(tid)
    client = object.__new__(codex_daemon._Client)
    client.identifier = 0
    client.effect_attempted = False
    client.launch_binding = launch.root, route
    monkeypatch.setattr(client, "_frame", lambda payload: pytest.fail("wrote to abandoned thread"))
    launch.select(41, str(uuid4()))
    with pytest.raises(ChatError, match="changed before input"):
        client.call("turn/steer", {}, effect=True)
    assert not client.effect_attempted


def test_standalone_with_dead_daemon_socket_still_registers(
    launch: Launch, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = str(uuid4())

    def refused(*args: object) -> bool:
        raise ConnectionRefusedError()

    monkeypatch.setattr(codex_daemon, "is_profile_daemon", refused)
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(ownership, "_darwin_process_argv", lambda pid: ["codex", "--no-daemon"])
    monkeypatch.setattr(
        hook_io, "hook_input", lambda event: {"session_id": tid, "cwd": str(launch.root.parent)}
    )
    route = registration.register("codex", "device", os.getpid(), str(launch.root))
    assert route is not None and route.logical_alias == "inbox"


def test_bound_cli_returns_exact_generation(
    launch: Launch, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import json

    from cross_agent_chat import install

    tid = str(uuid4())
    launch.select(41, tid)
    monkeypatch.setattr(install, "installed_device", lambda **kw: "device")
    monkeypatch.setattr(cli, "state_root", lambda: launch.root)
    assert cli.main(["codex-bind", "--thread-id", tid, "--client-pid", "41"]) == 0
    receipt = json.loads(capsys.readouterr().out)
    actual = launch.bind(tid)
    assert receipt["status"] == "bound" and receipt["generation"] == actual.generation
    assert (
        receipt["alias"] == "inbox" and receipt["client_pid"] == 41 and receipt["thread_id"] == tid
    )
    assert receipt["handle"].startswith("cac2.")


@pytest.mark.parametrize(
    "override",
    [
        {"id": str(uuid4())},
        {"originator": None},
        {"parentThreadId": str(uuid4())},
        {"attachedToThreadId": str(uuid4())},
        {"source": "exec"},
        {"canAcceptDirectInput": False},
    ],
)
def test_launch_read_rejects_other_threads(
    launch: Launch, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, override: dict[str, Any]
) -> None:
    tid = str(uuid4())

    launch.select(41, tid)
    route = launch.bind(tid)
    assert route.client is not None

    def construct(client: codex_daemon._Client, *args: object) -> None:
        client.peer_pid = 71

    response = {
        "id": tid,
        "source": "vscode",
        "cwd": str(tmp_path),
        "status": {"type": "idle"},
        "originator": "earlier-observer",
        "canAcceptDirectInput": True,
        "parentThreadId": None,
        "attachedToThreadId": None,
    }
    monkeypatch.setattr(codex_daemon._Client, "__init__", construct)
    monkeypatch.setattr(
        codex_daemon._Client, "call", lambda self, method, params: {"thread": response}
    )
    monkeypatch.setattr(codex_daemon._Client, "close", lambda self: None)
    assert READ_LAUNCH_THREAD(str(tmp_path), tid, route.client) == (71, str(tmp_path))
    client = codex_daemon._Client(launch.sockets[41], str(tmp_path), 1)
    ingress = codex_daemon.CodexDaemonIngress(launch.sockets[41], route)
    assert ingress._thread(client) == response
    ordinary = codex_daemon.CodexDaemonIngress(launch.sockets[41], replace(route, client=None))
    with pytest.raises(ChatError, match="original input"):
        ordinary._thread(client)
    response.update(override)
    with pytest.raises(ChatError):
        READ_LAUNCH_THREAD(str(tmp_path), tid, route.client)
    with pytest.raises(ChatError):
        ingress._thread(client)


def test_distinct_mapped_native_packages_in_the_selected_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = tmp_path / "profile"
    binaries = {}
    for pid, package in ((1, "standalone"), (2, "app-server-daemon")):
        base = profile / "packages" / package / "releases" / str(pid) / "bin"
        base.mkdir(parents=True)
        binary = base / "codex"
        binary.write_bytes(package.encode())
        binaries[pid] = binary

    def vnode(pid: int) -> tuple[int, int]:
        st = binaries[pid].stat()
        return st.st_dev, st.st_ino

    monkeypatch.setattr(ownership, "_owner_image_vnode", vnode)
    assert registration._codex_launch_binaries(profile, 1, binaries[1], 2, binaries[2])
    assert not registration._codex_launch_binaries(tmp_path, 1, binaries[1], 2, binaries[2])
    binaries[2].chmod(0o666)
    assert not registration._codex_launch_binaries(profile, 1, binaries[1], 2, binaries[2])
    binaries[2].chmod(0o755)
    monkeypatch.setattr(ownership, "_owner_image_vnode", lambda pid: (0, 0))
    assert not registration._codex_launch_binaries(profile, 1, binaries[1], 2, binaries[2])
