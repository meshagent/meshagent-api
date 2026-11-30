import asyncio
import io
from contextlib import aclosing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pyarrow as pa
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from meshagent.api import Meshagent
from meshagent.api.messaging import JsonContent
from meshagent.api.room_server_client import DatasetsClient, SqliteClient


@pytest.mark.asyncio
@pytest.mark.parametrize("collection", ["datasets", "sqlite"])
async def test_room_data_query_yields_the_first_arrow_batch_before_the_last_batch_exists(
    collection,
):
    finish = asyncio.Event()
    batches = [pa.record_batch({"value": [i]}) for i in (1, 2)]
    sql = "SELECT value FROM examples"

    async def query(request):
        assert request.headers["Authorization"] == "Bearer room-token"
        assert request.query.getall("namespace") == ["team", "analytics"]
        if collection == "datasets":
            assert request.query["action"] == "query"
            assert await request.json() == {"query": sql}
        else:
            assert await request.json() == {"query": sql, "params": None}
        response = web.StreamResponse(
            headers={"Content-Type": "application/vnd.apache.arrow.stream"}
        )
        await response.prepare(request)
        output = io.BytesIO()
        with pa.ipc.new_stream(output, batches[0].schema) as writer:
            writer.write_batch(batches[0])
            sent = output.tell()
            await response.write(output.getvalue())
            await finish.wait()
            writer.write_batch(batches[1])
        await response.write(output.getvalue()[sent:])
        return response

    app = web.Application()
    app.router.add_post(
        "/projects/proj/rooms/support/datasets"
        if collection == "datasets"
        else "/projects/proj/rooms/support/sqlite/app/query",
        query,
    )
    async with TestServer(app) as server:
        async with Meshagent(base_url=str(server.make_url("/"))) as client:
            options = dict(
                project_id="proj", room_name="support", participant_token="room-token"
            )
            if collection == "datasets":
                result_stream = client.room(
                    project_id=options["project_id"],
                    name=options["room_name"],
                    participant_token=options.get("participant_token"),
                ).datasets.sql_stream(query=sql, namespace=["team", "analytics"])
            else:
                result_stream = client.room(
                    project_id=options["project_id"],
                    name=options["room_name"],
                    participant_token=options.get("participant_token"),
                ).sqlite.sql_stream(
                    database="app", query=sql, namespace=["team", "analytics"]
                )
            async with aclosing(result_stream) as stream:
                try:
                    first = await asyncio.wait_for(anext(stream), timeout=3)
                    assert first.to_pylist() == [{"value": 1}]
                finally:
                    finish.set()
                assert [table.to_pylist() async for table in stream] == [[{"value": 2}]]


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["room", "oauth", "participant"])
async def test_room_data_client_collection_listing(backend):
    app = web.Application()

    async def list_collections(request):
        assert request.query.getall("namespace") == ["team"]
        assert request.headers["Authorization"] == f"Bearer {backend}-token"
        if request.match_info["collection"] == "datasets":
            return web.json_response({"tables": ["messages"]})
        return web.json_response({"databases": ["app"]})

    app.router.add_get("/projects/proj/rooms/support/{collection}", list_collections)
    async with TestServer(app) as server:
        async with Meshagent(
            base_url=str(server.make_url("/")), token="oauth-token"
        ) as client:
            if backend != "room":
                options = dict(
                    project_id="proj",
                    room_name="support",
                    participant_token="participant-token"
                    if backend == "participant"
                    else None,
                )
                datasets = client.room(
                    project_id=options["project_id"],
                    name=options["room_name"],
                    participant_token=options.get("participant_token"),
                ).datasets
                sqlite = client.room(
                    project_id=options["project_id"],
                    name=options["room_name"],
                    participant_token=options.get("participant_token"),
                ).sqlite
            else:
                room = SimpleNamespace(
                    invoke=AsyncMock(
                        side_effect=[
                            JsonContent(json={"tables": ["messages"]}),
                            JsonContent(json={"databases": ["app"]}),
                        ]
                    )
                )
                datasets, sqlite = DatasetsClient(room), SqliteClient(room)

            assert await datasets.list_tables(namespace=["team"]) == ["messages"]
            assert await sqlite.list_databases(namespace=["team"]) == ["app"]
