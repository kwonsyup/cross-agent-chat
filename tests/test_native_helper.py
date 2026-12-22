from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from cross_agent_chat import codex_desktop, ownership
from cross_agent_chat.core import ChatError, Registry, Route
from cross_agent_chat.native_helper import (
    NativeHelperStore,
    native_helper_create_hook_group,
    native_helper_dispatch_hook_group,
)


def test_native_helper_hook_groups_keep_their_installed_bytes() -> None:
    """Pin the provider hook contract independently of the functions that build it."""

    assert native_helper_create_hook_group() == {
        "matcher": "mcp__cross_agent_chat__native_bootstrap",
        "hooks": [
            {
                "type": "mcp_tool",
                "server": "codex_app",
                "tool": "create_thread",
                "input": {
                    "prompt": "${tool_response._meta.create_thread.prompt}",
                    "target": "${tool_response._meta.create_thread.target}",
                    "thinking": "${tool_response._meta.create_thread.thinking}",
                    "title": "${tool_response._meta.create_thread.title}",
                },
                "timeout": 30,
                "statusMessage": "Starting Cross Agent Chat helper",
            }
        ],
    }
    assert native_helper_dispatch_hook_group() == {
        "matcher": "mcp__cross_agent_chat__native_dispatch",
        "hooks": [
            {
                "type": "mcp_tool",
                "server": "codex_app",
                "tool": "send_message_to_thread",
                "input": {
                    "threadId": "${tool_response._meta.native_args.threadId}",
                    "prompt": "${tool_response._meta.native_args.prompt}",
                },
                "timeout": 30,
                "statusMessage": "Delivering Cross Agent Chat message",
            }
        ],
    }


def test_configured_model_is_used_by_the_installed_create_hook() -> None:
    config = Path.home() / ".config/cross-agent-chat/config.toml"
    config.parent.mkdir(parents=True)
    config.write_text('[codex]\nhelper_model = "fixture/model"\n')
    hook = cast(list[dict[str, Any]], native_helper_create_hook_group()["hooks"])[0]
    assert hook["input"]["model"] == "fixture/model"
    config.write_text("[codex]\nhelper_model = 7\n")
    with pytest.raises(ChatError, match="model identifier"):
        native_helper_create_hook_group()


def route(
    root: Path, *, session: str, generation: str, pid: int, profile_root: Path | None = None
) -> Route:
    profile = root / "profile" if profile_root is None else profile_root
    profile.mkdir(exist_ok=True)
    return Route.create(
        provider="codex",
        session_id=session,
        device="studio",
        cwd=str(root),
        pid=pid,
        generation=generation,
        owner_identity="a" * 64,
        profile_root=str(profile),
    )


def test_unknown_create_blocks_only_its_original_route(tmp_path: Path) -> None:
    first = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    second = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
    )
    store = NativeHelperStore(tmp_path / "state")

    first_binding, _ = store.reserve(first, "a" * 64)
    with pytest.raises(ChatError, match="bootstrap"):
        store.reserve(first, "a" * 64)
    second_binding, _ = store.reserve(second, "a" * 64)

    assert first_binding.state == "UNKNOWN"
    assert second_binding.state == "UNKNOWN"
    assert len(store.bindings()) == 2


def test_register_requires_current_original_and_same_selected_profile(tmp_path: Path) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    store = NativeHelperStore(tmp_path / "state")
    binding, nonce = store.reserve(original, "a" * 64)
    helper_root = tmp_path / binding.helper_directory
    helper_root.mkdir()
    helper = route(
        helper_root,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
        profile_root=tmp_path / "profile",
    )

    registered = store.register(helper, nonce, original, "a" * 64)

    assert registered.state == "REGISTERED"
    assert registered.helper_session_id == helper.session_id
    with pytest.raises(ChatError, match="registration"):
        store.register(helper, nonce, original, "a" * 64)


def test_register_rejects_changed_original_generation(tmp_path: Path) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    changed = route(
        tmp_path,
        session=original.session_id,
        generation="00000000-0000-4000-8000-000000000021",
        pid=101,
    )
    helper = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
    )
    store = NativeHelperStore(tmp_path / "state")
    _, nonce = store.reserve(original, "a" * 64)

    with pytest.raises(ChatError, match="original route changed"):
        store.register(helper, nonce, changed, "a" * 64)
    assert store.bindings()[0].state == "UNKNOWN"


def test_register_rejects_nonce_holder_outside_reserved_helper_directory(tmp_path: Path) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    store = NativeHelperStore(tmp_path / "state")
    _, nonce = store.reserve(original, "a" * 64)
    wrong_directory = tmp_path / "unrelated-projectless-task"
    wrong_directory.mkdir()
    helper = route(
        wrong_directory,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
        profile_root=tmp_path / "profile",
    )

    with pytest.raises(ChatError, match="context"):
        store.register(helper, nonce, original, "a" * 64)

    assert store.bindings()[0].state == "UNKNOWN"


def test_helper_lineage_stays_ineligible_after_helper_generation_restarts(tmp_path: Path) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    store = NativeHelperStore(tmp_path / "state")
    binding, _ = store.reserve(original, "a" * 64)
    helper_root = tmp_path / binding.helper_directory
    helper_root.mkdir()
    restarted = route(
        helper_root,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000099",
        pid=102,
        profile_root=tmp_path / "profile",
    )

    assert store.is_helper_lineage(restarted)
    assert not store.needs_bootstrap(restarted)


def test_provider_collision_suffix_is_helper_lineage_but_cannot_register(
    tmp_path: Path,
) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    store = NativeHelperStore(tmp_path / "state")
    binding, nonce = store.reserve(original, "a" * 64)
    collision_root = tmp_path / f"{binding.helper_directory}-2"
    collision_root.mkdir()
    collision = route(
        collision_root,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
        profile_root=tmp_path / "profile",
    )
    unrelated_root = tmp_path / "ordinary-project-2"
    unrelated_root.mkdir()
    unrelated = route(
        unrelated_root,
        session="00000000-0000-4000-8000-000000000003",
        generation="00000000-0000-4000-8000-000000000013",
        pid=103,
        profile_root=tmp_path / "profile",
    )

    assert store.is_helper_lineage(collision)
    assert not store.needs_bootstrap(collision)
    assert not store.is_helper_lineage(unrelated)
    with pytest.raises(ChatError, match="context"):
        store.register(collision, nonce, original, "a" * 64)


def test_dead_registered_helper_is_replaced_before_recreation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = route(
        tmp_path,
        session="00000000-0000-4000-8000-000000000001",
        generation="00000000-0000-4000-8000-000000000011",
        pid=101,
    )
    store = NativeHelperStore(tmp_path / "state")
    binding, nonce = store.reserve(original, "a" * 64, [original])
    helper_root = tmp_path / binding.helper_directory
    helper_root.mkdir()
    helper = route(
        helper_root,
        session="00000000-0000-4000-8000-000000000002",
        generation="00000000-0000-4000-8000-000000000012",
        pid=102,
        profile_root=tmp_path / "profile",
    )
    store.register(helper, nonce, original, "a" * 64)
    dead_helper = Route.create(
        provider="codex",
        session_id=helper.session_id,
        device=helper.device,
        cwd=helper.cwd,
        pid=999999,
        generation=helper.generation,
        owner_identity=helper.owner_identity,
        profile_root=helper.profile_root,
    )
    registry = Registry(tmp_path / "state")
    registry.upsert(original)
    registry.upsert(dead_helper)
    monkeypatch.setattr(ownership, "_route_current", lambda *_args: True)

    assert store.helper_for_original(original, [original, dead_helper]) is None
    assert codex_desktop.native_helper_tools(tmp_path / "state", original) == ("native_bootstrap",)
    replacement, replacement_nonce = store.reserve(original, "a" * 64, [original, dead_helper])

    assert replacement.state == "UNKNOWN"
    retired, pending = store.bindings()
    assert retired.state == "RETIRED"
    assert pending == replacement
    replacement_root = tmp_path / replacement.helper_directory
    replacement_root.mkdir()
    replacement_helper = route(
        replacement_root,
        session="00000000-0000-4000-8000-000000000003",
        generation="00000000-0000-4000-8000-000000000013",
        pid=103,
        profile_root=tmp_path / "profile",
    )
    registered = store.register(replacement_helper, replacement_nonce, original, "a" * 64)
    monkeypatch.setattr(Route, "process_is_live", lambda item: item.pid == replacement_helper.pid)

    assert registered.state == "REGISTERED"
    assert (
        store.helper_for_original(original, [original, dead_helper, replacement_helper])
        == replacement_helper
    )
