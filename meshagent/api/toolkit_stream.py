"""Content framing for deployed toolkit calls made outside the room protocol."""

import asyncio
import base64
import json
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from typing import TYPE_CHECKING

import aiohttp

from meshagent.api.error_codes import ErrorCode
from meshagent.api.messaging import (
    Content,
    _ControlContent,
    unpack_content_parts,
    unpack_message,
)
from meshagent.api.room_server_client import RoomException

if TYPE_CHECKING:
    from meshagent.api.client import Meshagent

TOOLKIT_CONTENT_TYPE = "application/vnd.meshagent.tool-content"
TOOLKIT_WS_PROTOCOL = "meshagent.toolkit.v1"
TOOLKIT_CONTENT_TYPES = frozenset(
    {"binary", "empty", "error", "file", "json", "link", "text"}
)
MAX_CONTENT_FRAME = 1024 * 1024 + 64 * 1024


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
        status = error.get("status", 502)
        raise RoomException(
            error.get("message") or "Toolkit invocation failed",
            status_code=status,
            code=ErrorCode.PERMISSION_DENIED if status == 403 else None,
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
    token: str,
    tool_input: Content | AsyncIterable[Content],
    *,
    websocket: bool,
) -> Content | AsyncIterator[Content]:
    headers = {**client._get_headers(), "Authorization": f"Bearer {token}"}
    if websocket:
        try:
            socket = await client._session.ws_connect(
                url,
                headers=headers,
                protocols=(TOOLKIT_WS_PROTOCOL,),
                max_msg_size=MAX_CONTENT_FRAME,
            )
        except aiohttp.WSServerHandshakeError as error:
            if error.status == 403:
                raise RoomException(
                    "Permission denied",
                    status_code=403,
                    code=ErrorCode.PERMISSION_DENIED,
                ) from error
            raise
        return await _result(_websocket(socket, tool_input))
    if not isinstance(tool_input, Content):
        raise ValueError("Streamed tool input requires WebSocket")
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
        if response.status == 403:
            raise RoomException(
                "Permission denied", status_code=403, code=ErrorCode.PERMISSION_DENIED
            )
        await client._raise_for_status(response)
        if response.content_type != "text/event-stream":
            raise RoomException("Expected a toolkit SSE response")
        return await _result(_sse(response))
    except BaseException:
        response.close()
        raise
