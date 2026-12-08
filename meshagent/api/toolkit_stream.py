"""Content framing for deployed toolkit calls made outside the room protocol."""

import asyncio
import base64
import json
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from typing import TYPE_CHECKING
from urllib.parse import quote

import aiohttp
from pydantic import ValidationError

from meshagent.api.error_codes import ErrorCode
from meshagent.api.messaging import (
    BinaryContent,
    Content,
    EmptyContent,
    ErrorContent,
    FileContent,
    JsonContent,
    LinkContent,
    TextContent,
    _ControlContent,
    unpack_content_parts,
    unpack_message,
)
from meshagent.api.room_server_client import RoomException
from meshagent.api.scheduled_task_runs import ScheduledScriptDiagnostic

if TYPE_CHECKING:
    from meshagent.api.client import Meshagent

TOOLKIT_CONTENT_TYPE = "application/vnd.meshagent.tool-content"
TOOLKIT_WS_PROTOCOL = "meshagent.toolkit.v1"
TOOLKIT_DEBUG_HEADER = "X-MeshAgent-Toolkit-Debug"
TOOLKIT_CONTENT_TYPES = frozenset(
    {"binary", "empty", "error", "file", "json", "link", "text"}
)
MAX_CONTENT_FRAME = 1024 * 1024 + 64 * 1024

_HTTP_ERRORS = {
    400: ("invalid_request", ErrorCode.INVALID_REQUEST),
    401: ("unauthorized", None),
    403: ("permission_denied", ErrorCode.PERMISSION_DENIED),
    404: ("not_found", ErrorCode.NOT_FOUND),
    409: ("conflict", ErrorCode.CONFLICT),
}


class RoomToolkitError(RoomException):
    def __init__(
        self,
        status_code: int,
        message: str,
        error_code: str | None = None,
        *,
        diagnostic: ScheduledScriptDiagnostic | None = None,
        content: ErrorContent | None = None,
    ) -> None:
        default_error_code, legacy_code = _HTTP_ERRORS.get(status_code, (None, None))
        self.error_code = error_code or default_error_code
        self.diagnostic = diagnostic
        self.content = content
        super().__init__(message, status_code=status_code, code=legacy_code)


def _toolkit_error(status: int, failure: object, fallback: str) -> RoomToolkitError:
    error = failure if isinstance(failure, dict) else {}
    message, code = error.get("message"), error.get("code")
    diagnostic = None
    if error.get("diagnostic") is not None:
        try:
            diagnostic = ScheduledScriptDiagnostic.model_validate(error["diagnostic"])
        except ValidationError:
            pass
    content = error.get("content")
    error_content = (
        ErrorContent.unpack(header=content, payload=b"")
        if isinstance(content, dict)
        and content.get("type") == "error"
        and isinstance(content.get("text"), str)
        else None
    )
    return RoomToolkitError(
        status,
        message if isinstance(message, str) else fallback,
        code if isinstance(code, str) else None,
        diagnostic=diagnostic,
        content=error_content,
    )


async def check_toolkit_response(response: aiohttp.ClientResponse) -> None:
    if 200 <= response.status < 300:
        return
    try:
        payload = await response.json(content_type=None)
    except (ValueError, aiohttp.ClientError):
        payload = None
    failure = payload.get("error") if isinstance(payload, dict) else None
    raise _toolkit_error(
        response.status,
        failure,
        f"Toolkit request failed (HTTP {response.status})",
    )


def validated_frame(content: Content) -> bytes:
    if content.to_json().get("type") not in TOOLKIT_CONTENT_TYPES:
        raise ValueError("Unsupported toolkit content type")
    return content.pack()


async def _sse(response: aiohttp.ClientResponse) -> AsyncGenerator[tuple[dict, bytes]]:
    body = bytearray()
    try:
        async for chunk in response.content.iter_chunked(64 * 1024):
            body.extend(chunk)
            while (boundary := body.find(b"\n\n")) >= 0:
                event = bytes(body[:boundary])
                del body[: boundary + 2]
                if len(event) > 4 * MAX_CONTENT_FRAME:
                    raise RoomException("Toolkit SSE event is too large")
                data = b"\n".join(
                    line[5:].lstrip(b" ")
                    for line in event.splitlines()
                    if line.startswith(b"data:")
                )
                if data:
                    value = json.loads(data)
                    yield (
                        value["content"],
                        base64.b64decode(value.get("data", ""), validate=True),
                    )
            if len(body) > 4 * MAX_CONTENT_FRAME:
                raise RoomException("Toolkit SSE event is too large")
    finally:
        response.close()


async def _websocket(
    socket: aiohttp.ClientWebSocketResponse,
    tool_input: Content | AsyncIterable[Content],
) -> AsyncGenerator[tuple[dict, bytes]]:
    async def send_stream(items: AsyncIterable[Content]) -> None:
        async for item in items:
            await socket.send_bytes(validated_frame(item))
        await socket.send_bytes(_ControlContent(method="close").pack())

    sender = None
    receive = None
    try:
        if isinstance(tool_input, AsyncIterable):
            await socket.send_bytes(_ControlContent(method="open").pack())
            sender = asyncio.create_task(send_stream(tool_input))
        else:
            await socket.send_bytes(validated_frame(tool_input))
        while True:
            if sender is None:
                message = await socket.receive()
            else:
                receive = asyncio.create_task(socket.receive())
                completed, _ = await asyncio.wait(
                    (sender, receive), return_when=asyncio.FIRST_COMPLETED
                )
                if sender in completed:
                    sender.result()
                    sender = None
                message = await receive
                receive = None
            if message.type is aiohttp.WSMsgType.BINARY:
                yield unpack_message(message.data)
            elif message.type in {
                aiohttp.WSMsgType.CLOSE,
                aiohttp.WSMsgType.CLOSED,
                aiohttp.WSMsgType.ERROR,
            }:
                return
            else:
                raise RoomException("Invalid toolkit WebSocket message")
    finally:
        tasks = [task for task in (sender, receive) if task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await socket.close()


def _require_close(header: dict) -> None:
    if header.get("type") != "control" or header.get("method") != "close":
        raise RoomException("Toolkit returned an unexpected frame")
    if error := header.get("error"):
        raise _toolkit_error(
            error.get("status", 502),
            error,
            "Toolkit invocation failed",
        )
    if header.get("status_code", 1000) != 1000:
        raise RoomException("Toolkit stream failed")


async def _result(
    frames: AsyncGenerator[tuple[dict, bytes]],
) -> Content | AsyncIterator[Content]:
    handed_off = False
    try:
        first = await anext(frames, None)
        if first is None:
            raise RoomException("Toolkit disconnected before returning a result")
        header, payload = first
        if header.get("type") == "control" and header.get("method") == "open":
            handed_off = True
            return _results(frames)
        if header.get("type") == "control":
            _require_close(header)
            raise RoomException("Toolkit returned no result")
        result = unpack_content_parts(header, payload)
        close = await anext(frames, None)
        if close is None:
            raise RoomException("Toolkit disconnected before completing the result")
        _require_close(close[0])
        return result
    finally:
        if not handed_off:
            await frames.aclose()


async def _results(
    frames: AsyncGenerator[tuple[dict, bytes]],
) -> AsyncIterator[Content]:
    try:
        async for header, payload in frames:
            if header.get("type") == "control":
                _require_close(header)
                return
            yield unpack_content_parts(header, payload)
        raise RoomException("Toolkit disconnected before closing its stream")
    finally:
        await frames.aclose()


async def invoke_toolkit(
    client: "Meshagent",
    url: str,
    token: str | None,
    tool_input: Content | AsyncIterable[Content],
    *,
    websocket: bool,
    native_http: bool = False,
    debug: bool = False,
) -> Content | AsyncIterator[Content]:
    headers = client._get_consistency_headers()
    if debug:
        headers[TOOLKIT_DEBUG_HEADER] = "true"
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if websocket:
        try:
            socket = await client._session.ws_connect(
                url,
                headers=headers,
                protocols=(TOOLKIT_WS_PROTOCOL,),
                max_msg_size=MAX_CONTENT_FRAME,
            )
        except aiohttp.WSServerHandshakeError as error:
            status = error.status if error.status >= 400 else 502
            raise RoomToolkitError(
                status, f"Toolkit WebSocket upgrade failed (HTTP {status})"
            ) from error
        except (aiohttp.ClientError, TimeoutError) as error:
            raise RoomToolkitError(
                502, "Toolkit WebSocket connection failed", "transport_error"
            ) from error
        return await _result(_websocket(socket, tool_input))
    if not isinstance(tool_input, Content):
        raise ValueError("Streamed tool input requires WebSocket")
    if native_http:
        if isinstance(tool_input, JsonContent):
            headers["Content-Type"] = "application/json"
            body = json.dumps(tool_input.json).encode()
        elif isinstance(tool_input, TextContent):
            headers["Content-Type"] = "text/plain; charset=utf-8"
            body = tool_input.text.encode()
        elif isinstance(tool_input, FileContent):
            headers["Content-Type"] = tool_input.mime_type
            headers["Content-Disposition"] = (
                f"attachment; filename*=UTF-8''{quote(tool_input.name, safe='')}"
            )
            body = tool_input.data
        elif isinstance(tool_input, BinaryContent) and not tool_input.headers:
            headers["Content-Type"] = "application/octet-stream"
            body = tool_input.data
        else:
            headers["Content-Type"] = TOOLKIT_CONTENT_TYPE
            body = validated_frame(tool_input)
        headers["Accept"] = "*/*"
        async with client._session.post(
            url, headers=headers, data=body, allow_redirects=False
        ) as response:
            await check_toolkit_response(response)
            if response.status == 204:
                return EmptyContent()
            kind = response.content_type
            disposition = response.content_disposition
            if disposition is not None and disposition.filename is not None:
                return FileContent(
                    name=disposition.filename,
                    mime_type=kind,
                    data=await response.read(),
                )
            if kind == "application/json":
                return JsonContent(json=await response.json())
            if kind == "text/plain":
                return TextContent(text=await response.text())
            if kind == "application/octet-stream":
                return BinaryContent(data=await response.read())
            if kind == "application/linkset+json":
                link = (await response.json())["linkset"][0]["item"][0]
                return LinkContent(url=link["href"], name=link.get("title", ""))
            if kind == "application/problem+json":
                problem = await response.json()
                return ErrorContent(text=problem["detail"], code=problem.get("code"))
            if kind == TOOLKIT_CONTENT_TYPE:
                return unpack_content_parts(*unpack_message(await response.read()))
            raise RoomException("Unexpected toolkit HTTP response media type")
    response = await client._session.post(
        url,
        headers={
            **headers,
            "Accept": "text/event-stream",
            "Content-Type": TOOLKIT_CONTENT_TYPE,
        },
        data=validated_frame(tool_input),
        allow_redirects=False,
    )
    try:
        await check_toolkit_response(response)
        if response.content_type != "text/event-stream":
            raise RoomException("Expected a toolkit SSE response")
        return await _result(_sse(response))
    except BaseException:
        response.close()
        raise
