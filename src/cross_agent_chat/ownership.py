"""Which live provider process owns a route, and which session a caller may send as."""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import pwd
import re
import shutil
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Final

from cross_agent_chat import claude_runtime, core, devin, grok
from cross_agent_chat.claude_runtime import ClaudeAgentUnlisted
from cross_agent_chat.core import (
    ChatError,
    Registry,
    Route,
    authenticate_sender,
    owner_anchor_path,
    require_private_file,
    session_key,
    valid_uuid,
)
from cross_agent_chat.devin import devin_binary, devin_profile_root
from cross_agent_chat.external import ExternalEndpoint, ExternalEndpointStore

PROC_PIDREGIONPATHINFO2: Final = 22


PROC_REGIONWITHPATHINFO_SIZE: Final = 1272


# Inside proc_regionwithpathinfo the 96-byte proc_regioninfo carries
# pri_address (u64) and pri_size (u64), then vnode_info_path whose vi_stat
# carries vst_dev (u32) and vst_ino (u64).
REGION_ADDRESS_OFFSET: Final = 80


REGION_SIZE_OFFSET: Final = 88


REGION_VSTAT_DEV_OFFSET: Final = 96


REGION_VSTAT_INO_OFFSET: Final = 104


REGION_SCAN_MAX: Final = 4096


PROC_PIDUNIQIDENTIFIERINFO: Final = 17


PROC_UNIQIDENTIFIERINFO_SIZE: Final = 56


# proc_uniqidentifierinfo: p_uuid[16], p_uniqueid (u64), p_puniqueid (u64),
# p_idversion (i32); both fields change on exec and survive a package delete.
UNIQ_UUID_OFFSET: Final = 0


UNIQ_UNIQUEID_OFFSET: Final = 16


UNIQ_IDVERSION_OFFSET: Final = 32


def recipient_profile_root(provider: str) -> str:
    if provider == "agy":
        return str((Path.home() / ".gemini" / "antigravity-cli").resolve())
    if provider == "grok":
        return str(grok.home())
    if provider == "devin":
        return str(devin_profile_root())
    value = os.environ.get("CODEX_HOME" if provider == "codex" else "CLAUDE_CONFIG_DIR")
    root = Path(value) if value else Path.home() / (".codex" if provider == "codex" else ".claude")
    return str(root.expanduser().resolve(strict=False))


def _process_identity_facts(pid: int) -> tuple[int, int, int]:
    """Return uid and BSD start time for one same-uid live process."""
    facts = core.process_facts(pid)
    if facts is None:
        raise ChatError("provider process identity is unavailable")
    return os.getuid(), facts.start_seconds, facts.start_microseconds


def recipient_owner_identity(
    provider: str, pid: int, profile_root: str | None = None
) -> tuple[str, Path]:
    """Bind a route to the provider executable, process birth, uid, and selected root."""
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    path_buffer = ctypes.create_string_buffer(4096)
    if libproc.proc_pidpath(pid, path_buffer, len(path_buffer)) <= 0:
        raise ChatError("provider process identity is unavailable")
    uid, start_seconds, start_microseconds = _process_identity_facts(pid)
    binary = _installed_name(Path(path_buffer.value.decode())).resolve(strict=True)
    if provider == "agy" and binary != _provider_binary("agy"):
        raise ChatError("process does not own the installed Antigravity CLI")
    if provider == "grok" and not grok.is_grok(binary):
        raise ChatError("process does not own the installed Grok CLI")
    if provider == "devin" and binary not in devin.devin_binaries():
        raise ChatError("provider process identity is unavailable")
    root = Path(profile_root or recipient_profile_root(provider)).expanduser().resolve(strict=False)
    payload = f"{provider}\0{binary}\0{uid}\0{start_seconds}\0{start_microseconds}\0{root}".encode()
    return hashlib.sha256(payload).hexdigest(), binary


def _owner_vnode_region(pid: int, address: int) -> tuple[int, int, int] | None:
    """Return (dev, ino, next address) of the region at-or-after ``address``, or None."""
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    libproc.proc_pidinfo.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_uint64,
        ctypes.c_void_p,
        ctypes.c_int,
    ]
    region = ctypes.create_string_buffer(PROC_REGIONWITHPATHINFO_SIZE)
    observed = libproc.proc_pidinfo(pid, PROC_PIDREGIONPATHINFO2, address, region, len(region))
    if observed != PROC_REGIONWITHPATHINFO_SIZE:
        return None
    device = int.from_bytes(
        region.raw[REGION_VSTAT_DEV_OFFSET : REGION_VSTAT_DEV_OFFSET + 4], sys.byteorder
    )
    inode = int.from_bytes(
        region.raw[REGION_VSTAT_INO_OFFSET : REGION_VSTAT_INO_OFFSET + 8], sys.byteorder
    )
    base = int.from_bytes(
        region.raw[REGION_ADDRESS_OFFSET : REGION_ADDRESS_OFFSET + 8], sys.byteorder
    )
    size = int.from_bytes(region.raw[REGION_SIZE_OFFSET : REGION_SIZE_OFFSET + 8], sys.byteorder)
    return device, inode, base + size


def _owner_image_vnode(pid: int, target: tuple[int, int] | None = None) -> tuple[int, int]:
    """Return the process's image vnode, or the ``target`` vnode when anchored.

    The lowest vnode-backed region is the running image's __TEXT. With a target, the
    remaining regions are scanned too, since an unrelated file may be mapped below the
    image after registration.
    """
    address = 0
    for _ in range(REGION_SCAN_MAX):
        observed = _owner_vnode_region(pid, address)
        if observed is None:
            break
        device, inode, next_address = observed
        if target is None or (device, inode) == target:
            return device, inode
        if next_address <= address:
            break
        address = next_address
    raise ChatError("provider process identity is unavailable")


def _owner_exec_facts(pid: int) -> tuple[bytes, int, int, int, int, int]:
    """Return the kernel exec generation and birth facts for one live process.

    ``p_uuid`` and ``p_idversion`` change on exec; ``p_uniqueid``, uid, and start
    time do not, and a package update changes none of them.
    """
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    libproc.proc_pidinfo.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_uint64,
        ctypes.c_void_p,
        ctypes.c_int,
    ]
    info = ctypes.create_string_buffer(PROC_UNIQIDENTIFIERINFO_SIZE)
    if (
        libproc.proc_pidinfo(pid, PROC_PIDUNIQIDENTIFIERINFO, 0, info, len(info))
        != PROC_UNIQIDENTIFIERINFO_SIZE
    ):
        raise ChatError("provider process identity is unavailable")
    p_uuid = info.raw[UNIQ_UUID_OFFSET : UNIQ_UUID_OFFSET + 16]
    uniqueid = int.from_bytes(
        info.raw[UNIQ_UNIQUEID_OFFSET : UNIQ_UNIQUEID_OFFSET + 8], sys.byteorder
    )
    idversion = int.from_bytes(
        info.raw[UNIQ_IDVERSION_OFFSET : UNIQ_IDVERSION_OFFSET + 4], sys.byteorder, signed=True
    )
    uid, start_seconds, start_microseconds = _process_identity_facts(pid)
    return p_uuid, uniqueid, idversion, uid, start_seconds, start_microseconds


def _owner_image_identity(
    provider: str,
    device: int,
    inode: int,
    uniqueid: int,
    idversion: int,
    p_uuid: bytes,
    uid: int,
    start_seconds: int,
    start_microseconds: int,
    profile_root: str,
) -> str:
    root = Path(profile_root).expanduser().resolve(strict=False)
    payload = (
        f"{provider}\0{device}\0{inode}\0{uniqueid}\0{idversion}\0{p_uuid.hex()}\0{uid}"
        f"\0{start_seconds}\0{start_microseconds}\0{root}"
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _owner_image_identity_for_vnode(
    provider: str, pid: int, device: int, inode: int, profile_root: str
) -> str:
    """Recompute the image identity around one already-observed vnode."""
    p_uuid, uniqueid, idversion, uid, start_seconds, start_microseconds = _owner_exec_facts(pid)
    return _owner_image_identity(
        provider,
        device,
        inode,
        uniqueid,
        idversion,
        p_uuid,
        uid,
        start_seconds,
        start_microseconds,
        profile_root,
    )


OWNER_ANCHOR_FIELDS: Final = frozenset(
    {
        "provider",
        "pid",
        "generation",
        "owner_identity",
        "profile_root",
        "image_dev",
        "image_ino",
        "image_identity",
    }
)


def _owner_anchor_document(
    root: Path, route: Route, owner_binary: Path
) -> dict[str, object] | None:
    """Build this generation's image anchor when kernel and path agree.

    Returns None on any disagreement or read failure, so the caller publishes an
    unanchored route instead of failing registration.
    """
    if route.owner_identity is None or route.profile_root is None:
        return None
    try:
        device, inode = _owner_image_vnode(route.pid)
        metadata = owner_binary.stat()
        if (device, inode) != (metadata.st_dev, metadata.st_ino):
            return None
        image_identity = _owner_image_identity_for_vnode(
            route.provider, route.pid, device, inode, route.profile_root
        )
    except (ChatError, OSError):
        return None
    return {
        "provider": route.provider,
        "pid": route.pid,
        "generation": route.generation,
        "owner_identity": route.owner_identity,
        "profile_root": route.profile_root,
        "image_dev": device,
        "image_ino": inode,
        "image_identity": image_identity,
    }


def _route_owner_anchor(root: Path, route: Route) -> tuple[int, int, str] | None:
    """Return the bound (dev, ino, image identity) for this route, or None.

    A present anchor that is not private, does not parse, or does not match this
    route raises, so callers fail closed instead of falling back to the path check.
    """
    path = owner_anchor_path(root, route.generation)
    try:
        require_private_file(path)
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ChatError("route owner anchor is invalid") from error
    image_identity = raw.get("image_identity") if isinstance(raw, dict) else None
    image_dev = raw.get("image_dev") if isinstance(raw, dict) else None
    image_ino = raw.get("image_ino") if isinstance(raw, dict) else None
    if (
        not isinstance(raw, dict)
        or set(raw) != OWNER_ANCHOR_FIELDS
        or raw["provider"] != route.provider
        or raw["pid"] != route.pid
        or raw["generation"] != route.generation
        or raw["owner_identity"] != route.owner_identity
        or raw["profile_root"] != route.profile_root
        or not isinstance(image_dev, int)
        or isinstance(image_dev, bool)
        or not isinstance(image_ino, int)
        or isinstance(image_ino, bool)
        or image_dev < 0
        or image_ino < 0
        or not isinstance(image_identity, str)
        or re.fullmatch(r"[0-9a-f]{64}", image_identity) is None
    ):
        raise ChatError("route owner anchor is invalid")
    return image_dev, image_ino, image_identity


def _anchored_owner_image_current(
    pid: int, provider: str, profile_root: str | None, bound: tuple[int, int, str]
) -> bool:
    """Recompute the bound image identity against the live process."""
    image_dev, image_ino, image_identity = bound
    device, inode = _owner_image_vnode(pid, (image_dev, image_ino))
    return (
        _owner_image_identity_for_vnode(
            provider, pid, device, inode, profile_root or recipient_profile_root(provider)
        )
        == image_identity
    )


def _anchored_owner_current(root: Path, route: Route) -> bool:
    """Decide owner currency only from this route's bound image anchor."""
    if route.owner_identity is None:
        return False
    try:
        bound = _route_owner_anchor(root, route)
    except ChatError:
        return False
    if bound is None:
        return False
    try:
        return _anchored_owner_image_current(route.pid, route.provider, route.profile_root, bound)
    except (ChatError, OSError):
        return False


def _route_owner_current(root: Path, route: Route) -> bool:
    """Check whether a route's owner is current: by anchor if anchored, else by path.

    An anchored route is checked against the running image's vnode, which survives the
    provider package being renamed or deleted. A malformed, foreign, or non-private
    anchor fails closed; a route with no owner identity is never current.
    """
    if route.owner_identity is None:
        return False
    try:
        bound = _route_owner_anchor(root, route)
    except ChatError:
        return False
    if bound is not None:
        try:
            return _anchored_owner_image_current(
                route.pid, route.provider, route.profile_root, bound
            )
        except (ChatError, OSError):
            return False
    profile = route.profile_root or recipient_profile_root(route.provider)
    try:
        return (
            recipient_owner_identity(route.provider, route.pid, profile)[0] == route.owner_identity
        )
    except (ChatError, OSError):
        return False


def _reusable_anchored_route(root: Path, provider: str, session_id: str, pid: int) -> Route | None:
    """Reuse one live anchored route when the provider path cannot be read again."""
    matches = [
        route
        for route in Registry(root).routes()
        if route.provider == provider and route.session_id == session_id and route.pid == pid
    ]
    if len(matches) != 1:
        return None
    route = matches[0]
    if not route.process_is_live() or not _anchored_owner_current(root, route):
        return None
    return route


def _provider_binary(provider: str) -> Path | None:
    """Discover the provider executable through the installed lookup path."""
    if provider == "claude":
        try:
            return claude_runtime.claude_binary()
        except ChatError:
            return None
    if provider == "devin":
        try:
            return devin_binary()
        except ChatError:
            return None
    if provider == "agy":
        from cross_agent_chat import agy

        try:
            return agy.binary()
        except ChatError:
            return None
    if provider == "grok":
        try:
            return grok.binary()
        except ChatError:
            return None
    found = shutil.which("codex")
    return None if found is None else Path(found)


def _courier_owner_binary(root: Path, route: Route) -> Path | None:
    """Resolve the owner's executable, using provider discovery only when its
    bound image anchor proves the same process still owns the route."""
    try:
        return recipient_owner_identity(route.provider, route.pid, route.profile_root)[1]
    except (ChatError, OSError):
        if _anchored_owner_current(root, route):
            return _provider_binary(route.provider)
        raise


def _hook_invoker_binary(pid: int) -> Path | None:
    """Resolve the executable of the process that spawned this hook command."""
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    path_buffer = ctypes.create_string_buffer(4096)
    if libproc.proc_pidpath(pid, path_buffer, len(path_buffer)) <= 0:
        return None
    try:
        return _installed_name(Path(path_buffer.value.decode())).resolve(strict=True)
    except OSError:
        return None


def _installed_name(running: Path) -> Path:
    """Antigravity updates itself by renaming the running program to ``agy.<time>.old``."""
    # Whoever can put a file beside the installed program could replace that one as well.
    if re.fullmatch(r"agy\.\d+\.old", running.name):
        return running.with_name("agy")
    return running


def nearest_owner(pid: int, owns: Callable[[Path], bool]) -> int | None:
    """The nearest provider CLI in a hook's or MCP server's same-user ancestry."""
    try:
        for _ in range(16):
            if pid <= 1:
                break
            facts = core.process_facts(pid)
            if facts is None:
                break
            executable = _hook_invoker_binary(pid)
            if executable is not None and owns(executable):
                return pid
            pid = facts.ppid
    except (ChatError, OSError):
        pass  # an unreadable ancestor means this is not a session we can prove
    return None


def _environment_alias(root: Path, pid: int) -> str | None:
    """CAC_ALIAS, unless another live process holds that alias.

    A session's environment passes to anything it starts (a `codex exec` worker,
    a delegated agent), including detached or re-parented workers whose ancestry
    no longer leads back to the session; none of them may take its address. A
    restarted session reclaims the alias once the previous holder is gone.
    """
    alias = os.environ.get("CAC_ALIAS") or None
    if alias is None:
        return None
    owner = Registry(root).live_alias_owner(alias)
    return alias if owner is None or owner.pid == pid else None


def _darwin_process_argv(pid: int) -> list[str]:
    """Read only the argv region of KERN_PROCARGS2. Do not decode or log env."""
    mib = (ctypes.c_int * 3)(1, 49, pid)
    size = ctypes.c_size_t()
    sysctl = ctypes.CDLL(None).sysctl
    if sysctl(mib, 3, None, ctypes.byref(size), None, 0) or not 4 < size.value <= 2**21:
        raise ChatError("Codex process argv is unavailable")
    data = ctypes.create_string_buffer(size.value)
    if sysctl(mib, 3, data, ctypes.byref(size), None, 0):
        raise ChatError("Codex process argv is unavailable")
    raw = data.raw[: size.value]
    count = int.from_bytes(raw[:4], sys.byteorder, signed=True)
    if not 1 <= count <= 8192:
        raise ChatError("Codex process argv is invalid")
    try:
        at = raw.index(b"\0", 4) + 1
        while raw[at] == 0:
            at += 1
        argv = []
        for _ in range(count):
            end = raw.index(b"\0", at)
            argv.append(os.fsdecode(raw[at:end]))
            at = end + 1
        return argv
    except (IndexError, ValueError) as error:
        raise ChatError("Codex process argv is invalid") from error


def _route_current(root: Path, expected: Route) -> bool:
    return (
        (expected.owner_identity is None or _route_owner_current(root, expected))
        and Registry(root).current(expected)
        and expected.process_is_live()
        and expected.cwd_is_available()
    )


SourceIdentity = Route | ExternalEndpoint


def _source_key(source: SourceIdentity) -> str:
    return (
        source.key
        if isinstance(source, ExternalEndpoint)
        else session_key(source.provider, source.session_id)
    )


def _source_current(root: Path, source: SourceIdentity) -> bool:
    return (
        ExternalEndpointStore(root).current(source)
        if isinstance(source, ExternalEndpoint)
        else _route_current(root, source)
    )


def _ancestor_routes(
    root: Path, provider: str, pid: int, session_id: str | None = None
) -> Iterator[Route]:
    routes = [
        r
        for r in Registry(root).routes()
        if r.provider == provider and (session_id is None or r.session_id == session_id)
    ]
    if not routes:
        return
    for _ in range(32):
        try:
            facts = core.process_facts(pid)
        except OSError:
            return
        if facts is None or facts.ppid <= 1 or facts.ppid == pid:
            return
        pid = facts.ppid
        matches = [r for r in routes if r.pid == pid and _route_current(root, r)]
        if len(matches) > 1:
            raise ChatError("addressable parent is ambiguous")
        yield from matches


def _installed_claude_caller(pid: int) -> bool:
    """Whether this process runs the installed Claude Code, however it was installed.

    A child may start its MCP server without the child marker, so its executable is
    the evidence that it is Claude and not another harness reading Claude's config.
    """
    invoker = _hook_invoker_binary(pid)
    if invoker is None:
        return False
    try:
        home = Path(pwd.getpwuid(os.getuid()).pw_dir)
        # Fixed places only: PATH and other variables belong to the caller.
        installs = (
            home / ".local/bin/claude",
            Path("/opt/homebrew/bin/claude"),
            Path("/usr/local/bin/claude"),
        )
        binary = next(path for path in installs if path.exists()).resolve(strict=True)
        image = binary.stat()
        return invoker == binary and _owner_image_vnode(pid) == (image.st_dev, image.st_ino)
    except (ChatError, KeyError, OSError, RuntimeError, StopIteration):
        return False


def runs_inside_claude(pid: int) -> bool:
    """Whether a live ancestor process is Claude Code itself."""
    for _ in range(32):
        try:
            facts = core.process_facts(pid)
        except OSError:
            return False
        if facts is None or facts.ppid <= 1:
            return False
        pid = facts.ppid
        if _installed_claude_caller(pid):
            return True
    return False


def outbound_parent(root: Path, provider: str, pid: int, thread_id: str | None) -> Route | None:
    """Select only a unique addressable ancestor, never a caller-chosen peer."""
    if provider == "codex":
        origin = os.environ.get("CODEX_THREAD_ID")
        if not origin or not thread_id or origin == thread_id:
            return None
        valid_uuid(thread_id, "Codex host thread identity")
        return next(_ancestor_routes(root, provider, pid, origin), None)
    if provider != "claude":
        return None
    selected = None
    nested = False
    for route in _ancestor_routes(root, provider, pid):
        if not nested and not claude_runtime.child_session() and not _installed_claude_caller(pid):
            return None
        nested = True
        try:
            claude_runtime.exact_agent(route.session_id, route.cwd)
        except ClaudeAgentUnlisted:
            continue
        if selected is not None:
            raise ChatError("addressable parent is ambiguous")
        selected = route
    if selected is None and (nested or os.environ.get("CLAUDE_CODE_TEAM_NAME")):
        raise ChatError(
            "no addressable CAC parent in the process ancestry; ask the native team-lead to relay"
        )
    return selected


def _named_sender(root: Path, provider: str, pid: int, session_id: str | None) -> Route | None:
    """The session that names itself in a call; several can share one service process."""
    from cross_agent_chat.wake import runs_in_shared_service

    routes = [r for r in Registry(root).routes() if r.provider == provider and r.pid == pid]
    for route in routes:
        if route.session_id == session_id:
            return route
    if routes and runs_in_shared_service(routes[0]):
        raise ChatError(f"exact {provider.capitalize()} sender is unavailable")
    return None  # a process of its own holds one session, whatever name it started under


def authenticate_mcp_sender(
    root: Path, provider: str, parent_pid: int, thread_id: str | None
) -> Route:
    if provider == "agy":
        from cross_agent_chat import agy

        owner = agy.owner_pid(parent_pid)
        if owner is None:
            raise ChatError("exact Antigravity sender is unavailable")
        parent_pid = owner
        # Conversations in Antigravity's shared server have one process between them.
        named = _named_sender(root, provider, owner, thread_id)
        if named is not None:
            return named
    if provider == "grok":
        owner = nearest_owner(parent_pid, grok.is_grok)
        if owner is None:
            raise ChatError("exact Grok sender is unavailable")
        parent_pid = owner
        named = _named_sender(root, provider, owner, os.environ.get("GROK_SESSION_ID"))
        if named is not None:
            return named
    return authenticate_sender(Registry(root).routes(), provider, parent_pid, thread_id)
