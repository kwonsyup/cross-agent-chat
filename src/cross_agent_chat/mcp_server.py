"""Bounded stdio MCP server: initialize, ping, and the caller's tools/list and tools/call."""

from __future__ import annotations

import io
import json
from collections.abc import Callable, Iterator
from enum import Enum, auto
from typing import IO, Final, NamedTuple, TextIO, cast

from cross_agent_chat.core import ChatError, bounded_message
from cross_agent_chat.mcp_update import Updater, take_over

TARGET_FIELDS = ("to", "recipient", "destination")
REPLY_HINTS = ("wait_for_reply", "request_reply")

MAX_FRAME_BYTES: Final = 65536

# Newest first. The tools-only surface is the same in each; an unknown client
# version gets the newest, as the MCP lifecycle specifies.
PROTOCOL_VERSIONS: Final = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")

PARSE_ERROR: Final = -32700
INVALID_REQUEST: Final = -32600
METHOD_NOT_FOUND: Final = -32601
INVALID_PARAMS: Final = -32602
INTERNAL_ERROR: Final = -32603


class MethodNotFound(Exception):
    """Raised by the dispatch callback for a method this server does not implement."""


class DroppedFrame(NamedTuple):
    message: str


def _discard_line_remainder(stream: IO[str] | IO[bytes], limit: int) -> None:
    while True:
        try:
            chunk = stream.readline(limit + 1)
        except UnicodeDecodeError:
            continue
        if chunk in ("", b"") or (
            chunk.endswith(b"\n") if isinstance(chunk, bytes) else chunk.endswith("\n")
        ):
            return


def read_frames(
    stream: IO[str] | IO[bytes], limit: int = MAX_FRAME_BYTES
) -> Iterator[bytes | DroppedFrame]:
    """Yield newline-delimited frames without ever allocating a whole oversized line.

    A frame longer than ``limit`` is dropped through its newline, so the next frame
    starts at a real boundary; undecodable input likewise costs exactly one frame.
    """
    while True:
        try:
            chunk = stream.readline(limit + 1)
        except UnicodeDecodeError:
            _discard_line_remainder(stream, limit)
            yield DroppedFrame("parse error")
            continue
        if chunk in ("", b""):
            return
        data = chunk if isinstance(chunk, bytes) else chunk.encode("utf-8")
        if len(data) > limit:
            if not data.endswith(b"\n"):
                _discard_line_remainder(stream, limit)
            yield DroppedFrame("request exceeds the bounded limit")
            continue
        yield data


def _success(identifier: object, result: object) -> dict[str, object]:
    return {"jsonrpc": "2.0", "id": identifier, "result": result}


def _error(identifier: object, code: int, message: str) -> dict[str, object]:
    return {"jsonrpc": "2.0", "id": identifier, "error": {"code": code, "message": message}}


def _valid_request_id(identifier: object) -> bool:
    # MCP request IDs are strings or integers; null, booleans, floats and
    # structured values are not valid even though base JSON-RPC is looser.
    return isinstance(identifier, str) or (
        isinstance(identifier, int) and not isinstance(identifier, bool)
    )


class _Phase(Enum):
    AWAIT_INITIALIZE = auto()
    AWAIT_INITIALIZED = auto()
    OPERATIONAL = auto()


def _initialize_params_error(params: dict[str, object]) -> str | None:
    protocol_version = params.get("protocolVersion")
    if not isinstance(protocol_version, str) or not protocol_version:
        return "initialize protocolVersion is invalid"
    if not isinstance(params.get("capabilities"), dict):
        return "initialize capabilities is invalid"
    client_info = params.get("clientInfo")
    if not isinstance(client_info, dict):
        return "initialize clientInfo is invalid"
    if not isinstance(client_info.get("name"), str):
        return "initialize clientInfo name is invalid"
    if not isinstance(client_info.get("version"), str):
        return "initialize clientInfo version is invalid"
    return None


class _Session:
    def __init__(
        self,
        *,
        emit: Callable[[object], None],
        initialize_result: Callable[[], dict[str, object]],
        dispatch: Callable[[str, dict[str, object]], object],
    ) -> None:
        self._emit = emit
        self._initialize_result = initialize_result
        self._dispatch = dispatch
        self._phase = _Phase.AWAIT_INITIALIZE
        self._seen_ids: set[object] = set()

    @property
    def operational(self) -> bool:
        return self._phase is _Phase.OPERATIONAL

    @property
    def seen_ids(self) -> set[object]:
        return self._seen_ids

    def resume(self, seen_ids: set[object]) -> None:
        """Carry on a session whose handshake an earlier version completed."""
        self._phase = _Phase.OPERATIONAL
        self._seen_ids = seen_ids

    def handle(self, message: object) -> None:
        if isinstance(message, list):
            if not message:
                self._emit(_error(None, INVALID_REQUEST, "invalid request"))
                return
            responses = [
                response
                for element in message
                if (response := self._handle_one(element, in_batch=True)) is not None
            ]
            # A batch of only notifications produces no output at all.
            if responses:
                self._emit(responses)
            return
        response = self._handle_one(message, in_batch=False)
        if response is not None:
            self._emit(response)

    def _handle_one(self, element: object, *, in_batch: bool) -> dict[str, object] | None:
        if not isinstance(element, dict) or element.get("jsonrpc") != "2.0":
            return _error(None, INVALID_REQUEST, "invalid request")
        if "id" not in element:
            # A notification never gets a response. notifications/initialized completes the
            # handshake only after a valid initialize; other notifications are accepted
            # silently, and a cancellation never undoes or authorizes replaying an effect.
            if (
                element.get("method") == "notifications/initialized"
                and self._phase is _Phase.AWAIT_INITIALIZED
            ):
                self._phase = _Phase.OPERATIONAL
            return None
        identifier = element["id"]
        if not _valid_request_id(identifier):
            return _error(None, INVALID_REQUEST, "invalid request")
        if identifier in self._seen_ids:
            return _error(identifier, INVALID_REQUEST, "request id was already used")
        self._seen_ids.add(identifier)
        method = element.get("method")
        if not isinstance(method, str):
            return _error(identifier, INVALID_REQUEST, "invalid request")
        params = element.get("params", {})
        if not isinstance(params, dict):
            return _error(identifier, INVALID_PARAMS, "invalid params")
        if method == "initialize":
            if in_batch:
                return _error(identifier, INVALID_REQUEST, "initialize must not be sent in a batch")
            if self._phase is not _Phase.AWAIT_INITIALIZE:
                return _error(identifier, INVALID_REQUEST, "session is already initialized")
            params_error = _initialize_params_error(params)
            if params_error is not None:
                return _error(identifier, INVALID_PARAMS, params_error)
            self._phase = _Phase.AWAIT_INITIALIZED
            requested = params["protocolVersion"]
            result = {
                **self._initialize_result(),
                "protocolVersion": requested
                if requested in PROTOCOL_VERSIONS
                else PROTOCOL_VERSIONS[0],
            }
            return _success(identifier, result)
        if method == "ping":
            return _success(identifier, {})
        if self._phase is not _Phase.OPERATIONAL:
            return _error(identifier, INVALID_REQUEST, "session is not initialized")
        try:
            return _success(identifier, self._dispatch(method, cast(dict[str, object], params)))
        except MethodNotFound:
            return _error(identifier, METHOD_NOT_FOUND, "method not found")
        except ChatError as error:
            return _error(identifier, INVALID_PARAMS, str(error))
        except Exception:
            return _error(identifier, INTERNAL_ERROR, "internal error")


def serve(
    *,
    stream: TextIO,
    emit: Callable[[object], None],
    initialize_result: Callable[[], dict[str, object]],
    dispatch: Callable[[str, dict[str, object]], object],
    updater: Updater | None = None,
    continue_fd: int | None = None,
) -> None:
    """Run one stdio JSON-RPC session until the input stream ends.

    ``emit`` receives one response object, or one array for a batch, per line. Until
    ``initialize`` and ``notifications/initialized`` complete, anything but
    ``initialize`` and ``ping`` is refused before reaching ``dispatch``.
    """
    session = _Session(emit=emit, initialize_result=initialize_result, dispatch=dispatch)
    # Reading bytes keeps each malformed UTF-8 frame to one dropped line; already
    # decoded text streams work too.
    source: IO[str] | IO[bytes] = stream.buffer if isinstance(stream, io.TextIOWrapper) else stream
    if continue_fd is not None:
        source, command, seen = take_over(continue_fd)
        session.resume(seen)
        if updater is not None:
            # This process was started by its release path; updates arrive at the command.
            updater.command = command
    for frame in read_frames(source):
        if isinstance(frame, DroppedFrame):
            emit(_error(None, PARSE_ERROR, frame.message))
            continue
        if updater is not None and session.operational:
            updater.hand_over(frame, source, session.seen_ids)
        try:
            message = json.loads(frame)
        except (json.JSONDecodeError, UnicodeDecodeError):
            emit(_error(None, PARSE_ERROR, "parse error"))
            continue
        session.handle(message)


def normalize_send_arguments(arguments: dict[str, object]) -> tuple[str, str]:
    if "reply_to" in arguments:
        raise ChatError("reply_to is selected by the authenticated session")
    allowed = {*TARGET_FIELDS, "message", *REPLY_HINTS}
    unknown = set(arguments) - allowed
    if unknown:
        raise ChatError(f"unknown field: {sorted(unknown)[0]}")
    targets = [field for field in TARGET_FIELDS if field in arguments]
    if len(targets) != 1:
        raise ChatError("exactly one target field is required")
    for hint in REPLY_HINTS:
        if hint in arguments and arguments[hint] is not False:
            raise ChatError("blocking replies are not supported")
    target = arguments[targets[0]]
    message = arguments.get("message")
    if not isinstance(target, str) or not target.strip():
        raise ChatError("target is invalid")
    if not isinstance(message, str):
        raise ChatError("message is invalid")
    return target, bounded_message(message)
