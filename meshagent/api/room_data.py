import asyncio
import base64
import io
import json
from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING
from urllib.parse import quote
from uuid import uuid4

import aiohttp
import pyarrow as pa

from meshagent.api.error_codes import ErrorCode
from meshagent.api.http import MESHAGENT_CONSISTENCY_HEADER, MeshagentConsistency
from meshagent.api.messaging import BinaryContent, Content, EmptyContent, JsonContent
from meshagent.api.room_server_client import RoomException

if TYPE_CHECKING:
    from meshagent.api.client import Meshagent


_ARROW_STREAM = "application/vnd.apache.arrow.stream"
_SQLITE_FILE = "application/vnd.sqlite3"
_FRAME_HEADER = "meshagent-frame"
_QUERY_ID_HEADER = "meshagent-query-id"
_URL_SELECTORS = ("namespace", "branch", "version", "ignore_missing")
_QUERY_COMMANDS = {"open_sql_query": "open-query", "execute_sql": "execute"}

_DATASET_COLLECTION_ROUTES = {
    "list_tables": ("GET", None),
    "list_branches": ("GET", "list-branches"),
    "create_branch": ("POST", "create-branch"),
    "delete_branch": ("DELETE", "delete-branch"),
    "execute_sql_statement": ("POST", "execute-statement"),
    **{operation: ("POST", action) for operation, action in _QUERY_COMMANDS.items()},
}
_SQLITE_DATABASE_ROUTES = {
    "inspect_database": ("GET", "", "name"),
    "create_database": ("PUT", "", "name"),
    "drop_database": ("DELETE", "", "name"),
    "get_database_settings": ("GET", "/settings", "name"),
    "update_database_settings": ("PATCH", "/settings", "name"),
    "flush_database": ("POST", "/flush", "name"),
    "list_tables": ("GET", "/tables", "database"),
    "execute_sql_statement": ("POST", "/execute", "database"),
    "execute_sql_batch": ("POST", "/batch", "database"),
}
_TABLE_ROUTES = {
    "inspect": ("GET", "", "table"),
    "drop_table": ("DELETE", "", "name"),
    "rename_table": ("POST", "/rename", "name"),
    "add_columns": ("PUT", "/columns", "table"),
    "drop_columns": ("POST", "/drop-columns", "table"),
    "update": ("PATCH", "/rows", "table"),
    "delete": ("POST", "/delete-rows", "table"),
    "count": ("POST", "/count", "table"),
}
_DATASET_TABLE_ROUTES = {
    **_TABLE_ROUTES,
    "register_table": ("POST", "/register", "name"),
    "import_storage": ("POST", "/import", "table"),
    "export_storage": ("POST", "/export", "table"),
    "list_versions": ("GET", "/versions", "table"),
    "list_indexes": ("GET", "/indexes", "table"),
    "create_index": ("POST", "/indexes", "table"),
    "drop_index": ("DELETE", "/indexes", "table"),
    "update_column_metadata": ("PATCH", "/columns", "table"),
    "insert": ("POST", "/insert", "table"),
    "merge": ("POST", "/merge", "table"),
    "stats": ("POST", "/stats", "table"),
    "optimize": ("POST", "/optimize", "table"),
    "restore": ("POST", "/restore", "table"),
}


def _upload_part(boundary: str, name: str, content_type: str, data: bytes):
    yield (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{name}"\r\n'
        f"Content-Type: {content_type}\r\n\r\n"
    ).encode("ascii")
    yield data
    yield b"\r\n"


class _ArrowResponse(io.RawIOBase):
    def __init__(self, response: aiohttp.StreamReader):
        self._response = response
        self._loop = asyncio.get_running_loop()

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: bytearray) -> int:
        read = asyncio.run_coroutine_threadsafe(
            self._response.read(len(buffer)), self._loop
        )
        data = read.result()
        buffer[: len(data)] = data
        return len(data)


class RoomDataHttpBackend:
    """HTTP transport for the room's dataset and SQLite clients."""

    def __init__(
        self,
        *,
        base_url: str,
        project_id: str,
        room_name: str,
        session: aiohttp.ClientSession,
        participant_token: str | None = None,
        token: str | None = None,
        consistency: MeshagentConsistency = "fast",
    ):
        project = quote(project_id, safe="")
        room = quote(room_name, safe="")
        self._root = f"{base_url.rstrip('/')}/projects/{project}/rooms/{room}"
        self._session = session
        self._headers = {MESHAGENT_CONSISTENCY_HEADER: consistency}
        credential = participant_token if participant_token is not None else token
        if credential is not None:
            self._headers["Authorization"] = f"Bearer {credential}"

    @staticmethod
    def _selectors(arguments: dict) -> list[tuple[str, str]]:
        selectors = [("namespace", part) for part in (arguments.get("namespace") or [])]
        for key in _URL_SELECTORS[1:]:
            value = arguments.get(key)
            if value is not None:
                selectors.append(
                    (key, str(value).lower() if isinstance(value, bool) else str(value))
                )
        return selectors

    @staticmethod
    async def _raise_for_status(response: aiohttp.ClientResponse) -> None:
        if response.status < 400:
            return
        try:
            data = await response.json()
        except (aiohttp.ContentTypeError, ValueError):
            data = None
        detail = data.get("error") if isinstance(data, dict) else None
        if isinstance(detail, dict) and isinstance(detail.get("message"), str):
            raise RoomException(
                detail["message"], status_code=response.status, code=detail.get("code")
            )
        raise RoomException(
            response.reason or "Room data request failed", status_code=response.status
        )

    async def invoke(
        self,
        *,
        collection: str,
        operation: str,
        arguments: dict,
        arrow: bytes | None = None,
    ) -> Content:
        path = f"{self._root}/{collection}"
        selectors = self._selectors(arguments)
        body = {
            key: value for key, value in arguments.items() if key not in _URL_SELECTORS
        }
        if collection == "datasets" and operation in _DATASET_COLLECTION_ROUTES:
            method, action = _DATASET_COLLECTION_ROUTES[operation]
            if action is not None:
                selectors.append(("action", action))
            if arrow is not None:
                if arrow:
                    body["params_arrow"] = base64.b64encode(arrow).decode("ascii")
                arrow = None
        elif collection == "sqlite" and operation == "list_databases":
            method = "GET"
        elif collection == "sqlite" and operation in _QUERY_COMMANDS:
            method = "POST"
            path += "/" + quote(body.pop("database"), safe="")
            selectors.append(("action", _QUERY_COMMANDS[operation]))
        elif operation in ("close_sql_query", "cancel_sql_query"):
            method, action = (
                ("DELETE", "close-query")
                if operation == "close_sql_query"
                else ("POST", "cancel-query")
            )
            selectors.extend((("action", action), ("query_id", body.pop("query_id"))))
        elif collection == "sqlite" and operation in _SQLITE_DATABASE_ROUTES:
            method, suffix, key = _SQLITE_DATABASE_ROUTES[operation]
            path += "/" + quote(body.pop(key), safe="") + suffix
        else:
            routes = (
                _DATASET_TABLE_ROUTES if collection == "datasets" else _TABLE_ROUTES
            )
            if operation not in routes:
                raise RoomException(
                    f"{collection}.{operation} is unavailable over HTTP",
                    code=ErrorCode.INVALID_REQUEST,
                )
            method, suffix, key = routes[operation]
            if collection == "sqlite":
                path += "/" + quote(body.pop("database"), safe="") + "/tables"
            path += "/" + quote(body.pop(key), safe="") + suffix
            if operation == "drop_index":
                path += "/" + quote(body.pop("name"), safe="")
            if operation == "update_column_metadata":
                path += "/" + quote(body.pop("column"), safe="")

        headers = self._headers
        if arrow is not None:
            headers = {**headers, "Content-Type": _ARROW_STREAM}
            json_body = None
        else:
            json_body = body if method in ("PUT", "PATCH", "POST") else None
        async with self._session.request(
            method, path, headers=headers, params=selectors, json=json_body, data=arrow
        ) as response:
            await self._raise_for_status(response)
            if response.status == 204:
                return EmptyContent()
            if response.content_type == _ARROW_STREAM:
                query_id = response.headers.get(_QUERY_ID_HEADER)
                content_headers = {"kind": "schema", "content_type": _ARROW_STREAM}
                if query_id is not None:
                    content_headers = {"kind": "query", "query_id": query_id}
                return BinaryContent(
                    headers=content_headers, data=await response.read()
                )
            return JsonContent(json=await response.json())

    def query_datasets(
        self, *, body: dict, namespace: list[str] | None, branch: str | None
    ) -> AsyncIterator[pa.Table]:
        selectors = self._selectors({"namespace": namespace, "branch": branch})
        selectors.append(("action", "query"))
        return self._query("/datasets", body, selectors)

    def query_sqlite(
        self, *, database: str, query: str, params: object, namespace: list[str] | None
    ) -> AsyncIterator[pa.Table]:
        return self._query(
            f"/sqlite/{quote(database, safe='')}/query",
            {"query": query, "params": params},
            self._selectors({"namespace": namespace}),
        )

    def search(self, *, collection: str, arguments: dict) -> AsyncIterator[pa.Table]:
        body = {
            key: value for key, value in arguments.items() if key not in _URL_SELECTORS
        }
        body.pop("kind", None)
        table = quote(body.pop("table"), safe="")
        if collection == "sqlite":
            database = quote(body.pop("database"), safe="")
            path = f"/sqlite/{database}/tables/{table}/search"
        else:
            path = f"/datasets/{table}/search"
        return self._query(path, body, self._selectors(arguments))

    def read_sql_query(
        self, *, collection: str, query_id: str
    ) -> AsyncIterator[pa.Table]:
        return self._query(
            f"/{collection}",
            None,
            [("action", "read-query"), ("query_id", query_id)],
            method="GET",
        )

    async def write(
        self,
        *,
        collection: str,
        operation: str,
        input: AsyncIterator[Content],
        request_next: Callable[[], None],
    ) -> None:
        first = await anext(input)
        if isinstance(first, BinaryContent):
            start = first.headers
            schema = first.data
            upload_format = "arrow"
        elif isinstance(first, JsonContent):
            start = first.json
            schema = b""
            upload_format = "rows"
        else:
            raise RoomException(
                "Expected table upload options", code=ErrorCode.INVALID_REQUEST
            )

        create = operation == "create_table"
        table = quote(start["name" if create else "table"], safe="")
        if collection == "sqlite":
            database = quote(start["database"], safe="")
            path = f"/sqlite/{database}/tables/{table}"
        else:
            path = f"/datasets/{table}"
        if not create:
            path += f"/{operation}"

        options = {
            key: start[key] for key in ("mode", "metadata", "on") if key in start
        }
        options["format"] = upload_format
        boundary = uuid4().hex

        # One part per SDK chunk preserves the Lance commit and schema boundaries.
        async def upload():
            for block in _upload_part(
                boundary, "options", "application/json", json.dumps(options).encode()
            ):
                yield block
            if schema:
                for block in _upload_part(boundary, "schema", _ARROW_STREAM, schema):
                    yield block
            while True:
                request_next()
                chunk = await anext(input, None)
                if chunk is None:
                    break
                if isinstance(chunk, BinaryContent):
                    payload = _upload_part(boundary, "batch", _ARROW_STREAM, chunk.data)
                elif isinstance(chunk, JsonContent):
                    payload = _upload_part(
                        boundary,
                        "rows",
                        "application/json",
                        json.dumps(chunk.json).encode(),
                    )
                else:
                    raise RoomException(
                        "Unexpected table upload data", code=ErrorCode.INVALID_REQUEST
                    )
                for block in payload:
                    yield block
            yield (f"--{boundary}--\r\n").encode("ascii")

        async with self._session.request(
            "PUT" if create else "POST",
            self._root + path,
            headers={
                **self._headers,
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            params=self._selectors(start),
            data=upload(),
        ) as response:
            await self._raise_for_status(response)

    def watch_table(
        self,
        *,
        table: str,
        namespace: list[str] | None,
        branch: str | None,
        poll_interval_seconds: float,
    ) -> AsyncIterator[Content]:
        return self._read_parts(
            "POST",
            f"/datasets/{quote(table, safe='')}/watch",
            self._selectors({"namespace": namespace, "branch": branch}),
            {"poll_interval_seconds": poll_interval_seconds},
        )

    async def backup(
        self, *, database: str, namespace: list[str] | None
    ) -> AsyncIterator[Content]:
        parts = self._read_parts(
            "GET",
            f"/sqlite/{quote(database, safe='')}/backup",
            self._selectors({"namespace": namespace}),
            None,
        )
        try:
            async for part in parts:
                if (
                    isinstance(part, JsonContent)
                    and part.json.get("kind") == "complete"
                ):
                    yield BinaryContent(headers=part.json, data=b"")
                else:
                    yield part
        finally:
            await parts.aclose()

    async def restore(
        self,
        *,
        database: str,
        namespace: list[str] | None,
        input: AsyncIterator[Content],
        request_next: Callable[[], None],
    ) -> BinaryContent:
        first = await anext(input)
        if not isinstance(first, BinaryContent) or first.headers.get("kind") != "start":
            raise RoomException(
                "Expected SQLite restore options", code=ErrorCode.INVALID_REQUEST
            )
        boundary = uuid4().hex

        async def upload():
            while True:
                request_next()
                chunk = await anext(input)
                if not isinstance(chunk, BinaryContent):
                    raise RoomException(
                        "Invalid SQLite upload data", code=ErrorCode.INVALID_REQUEST
                    )
                kind = chunk.headers.get("kind")
                if kind == "abort":
                    break
                if kind == "complete":
                    for block in _upload_part(
                        boundary,
                        "digest",
                        "application/json",
                        json.dumps(chunk.headers).encode(),
                    ):
                        yield block
                    break
                for block in _upload_part(boundary, "data", _SQLITE_FILE, chunk.data):
                    yield block
            yield (f"--{boundary}--\r\n").encode("ascii")

        async with self._session.put(
            f"{self._root}/sqlite/{quote(database, safe='')}/restore",
            headers={
                **self._headers,
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            params=self._selectors({"namespace": namespace}),
            data=upload(),
        ) as response:
            await self._raise_for_status(response)
            return BinaryContent(headers=await response.json(), data=b"")

    async def _read_parts(
        self,
        method: str,
        path: str,
        selectors: list[tuple[str, str]],
        body: dict | None,
    ) -> AsyncIterator[Content]:
        async with self._session.request(
            method,
            self._root + path,
            headers={**self._headers, "Accept": "multipart/mixed"},
            params=selectors,
            json=body,
        ) as response:
            await self._raise_for_status(response)
            if response.content_type != "multipart/mixed":
                raise RoomException(
                    "Expected a multipart response",
                    code=ErrorCode.UNEXPECTED_RESPONSE_TYPE,
                )
            async for part in aiohttp.MultipartReader(
                response.headers, response.content
            ):
                if not isinstance(part, aiohttp.BodyPartReader):
                    raise RoomException(
                        "Unexpected room data response part",
                        code=ErrorCode.UNEXPECTED_RESPONSE_TYPE,
                    )
                kind = part.headers.get("Content-Type")
                if kind in (_ARROW_STREAM, _SQLITE_FILE):
                    yield BinaryContent(
                        headers=json.loads(part.headers[_FRAME_HEADER]),
                        data=bytes(await part.read()),
                    )
                elif kind == "application/json":
                    payload = await part.json()
                    if payload.get("kind") == "error":
                        raise RoomException(
                            payload["message"], code=payload.get("code")
                        )
                    yield JsonContent(json=payload)
                else:
                    raise RoomException(
                        "Unexpected room data response part",
                        code=ErrorCode.UNEXPECTED_RESPONSE_TYPE,
                    )

    async def _query(
        self,
        path: str,
        body: dict | None,
        selectors: list[tuple[str, str]],
        *,
        method: str = "POST",
    ) -> AsyncIterator[pa.Table]:
        async with self._session.request(
            method,
            self._root + path,
            headers={**self._headers, "Accept": _ARROW_STREAM},
            params=selectors,
            json=body,
        ) as response:
            await self._raise_for_status(response)
            if response.content_type != _ARROW_STREAM:
                raise RoomException(
                    "Expected an Arrow IPC response",
                    code=ErrorCode.UNEXPECTED_RESPONSE_TYPE,
                )
            reader = await asyncio.to_thread(
                pa.ipc.open_stream,
                io.BufferedReader(
                    _ArrowResponse(response.content), buffer_size=64 * 1024
                ),
            )
            while True:
                batch = await asyncio.to_thread(next, reader, None)
                if batch is None:
                    return
                yield pa.Table.from_batches([batch])


class RoomDataClientFactory[ClientT]:
    def __init__(
        self, client: "Meshagent", create: Callable[[RoomDataHttpBackend], ClientT]
    ):
        self._client = client
        self._create = create

    def for_room(
        self,
        *,
        project_id: str,
        room_name: str,
        participant_token: str | None = None,
    ) -> ClientT:
        """Scope the client to a room, with an optional participant credential."""
        return self._create(
            RoomDataHttpBackend(
                base_url=self._client.base_url,
                project_id=project_id,
                room_name=room_name,
                token=self._client.token,
                participant_token=participant_token,
                consistency=self._client.consistency,
                session=self._client._session,
            )
        )
