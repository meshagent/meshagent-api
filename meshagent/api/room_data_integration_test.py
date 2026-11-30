"""Run the same data client operations against both transports on a local room."""

import asyncio
import os
from contextlib import aclosing
from pathlib import Path
from statistics import median
from time import perf_counter
from urllib.parse import urlsplit, urlunsplit

import pyarrow as pa
import pytest
import pytest_asyncio

from meshagent.api import (
    Meshagent,
    RoomClient,
    SqliteSqlCommand,
    SqliteSqlQuery,
    WebSocketClientProtocol,
)
from meshagent.api.room_server_client import RoomException


@pytest.fixture
def room_data_endpoint():
    endpoint = os.environ.get("MESHAGENT_ROOM_DATA_TEST_ENDPOINT")
    if not endpoint:
        pytest.skip("The room data test requires a local cloud room server fixture")
    url = urlsplit(endpoint)
    assert url.scheme == "http" and url.hostname in {"localhost", "127.0.0.1", "::1"}
    token = os.environ["MESHAGENT_ROOM_DATA_TEST_TOKEN"]
    socket_url = urlunsplit(("ws", url.netloc, "/rooms/room", "", ""))
    return endpoint, socket_url, token


@pytest_asyncio.fixture(params=["room", "http"])
async def data_client(request, room_data_endpoint):
    endpoint, socket_url, token = room_data_endpoint
    namespace = ["integration", request.param]
    if request.param == "http":
        async with Meshagent(base_url=endpoint) as meshagent:
            room = meshagent.room(
                project_id="project", name="room", participant_token=token
            )
            yield room.datasets, room.sqlite, namespace
    else:
        protocol = WebSocketClientProtocol(url=socket_url, token=token)
        async with RoomClient(protocol_factory=protocol.create_factory()) as client:
            yield client.datasets, client.sqlite, namespace


@pytest.mark.asyncio
async def test_toolkit_script_runs_unmodified_with_the_python_sdk(room_data_endpoint):
    endpoint, _, token = room_data_endpoint
    source = (
        Path(__file__).resolve().parents[4]
        / "rust/cloud-room-server/tests/fixtures/room_toolkit_parity.py"
    )
    async with Meshagent(base_url=endpoint, token=token) as meshagent:
        bindings = {"meshagent": meshagent}
        exec(compile(source.read_text(), str(source), "exec"), bindings)
        result = await bindings["exercise"]({"namespace": ["parity", "python"]})
    assert result == {
        "dataset": [
            {"value": 1, "label": "one"},
            {"value": 3, "label": "three"},
            {"value": None, "label": None},
        ],
        "sqlite": [{"value": 7}],
    }


@pytest.mark.asyncio
async def test_dataset_table_operations(data_client):
    datasets, _, namespace = data_client
    schema = pa.schema([("id", pa.int64()), ("label", pa.string())])

    async def chunks():
        for value in [1, 2]:
            yield pa.record_batch([[value], [str(value)]], schema=schema)

    await datasets.create_table_from_data_stream(
        name="query", chunks=chunks(), schema=schema, namespace=namespace
    )
    assert await datasets.inspect(table="query", namespace=namespace) == schema
    assert await datasets.list_tables(namespace=namespace) == ["query"]
    await datasets.rename_table(name="query", new_name="events", namespace=namespace)
    await datasets.insert(
        table="events", records=[{"id": 3, "label": "3"}], namespace=namespace
    )
    assert (
        await datasets.count(table="events", where="id > 0", namespace=namespace) == 3
    )
    search = await datasets.search(
        table="events", where="id = 3", select=["label"], namespace=namespace
    )
    assert search.to_pylist() == [{"label": "3"}]
    opened = await datasets.open_sql_query(
        query="SELECT id FROM events ORDER BY id", namespace=namespace
    )
    try:
        chunks = [
            rows async for rows in datasets.read_sql_query(query_id=opened.query_id)
        ]
        assert pa.concat_tables(chunks).column("id").to_pylist() == [1, 2, 3]
    finally:
        await datasets.close_sql_query(query_id=opened.query_id)
    async with aclosing(
        datasets.watch_table(table="events", namespace=namespace)
    ) as watch:
        async with asyncio.timeout(5):
            initial = []
            async for event in watch:
                if event.kind == "ready":
                    break
                initial.extend(event.table.column("id").to_pylist())
            assert sorted(initial) == [1, 2, 3]
            await datasets.insert(
                table="events", records=[{"id": 4, "label": "4"}], namespace=namespace
            )
            async for event in watch:
                if (
                    event.table is not None
                    and "id" in event.table.column_names
                    and 4 in event.table.column("id").to_pylist()
                ):
                    break
            else:
                pytest.fail("Dataset watch ended before the committed row arrived")
    await datasets.drop_table(name="events", namespace=namespace)
    assert await datasets.list_tables(namespace=namespace) == []


@pytest.mark.asyncio
async def test_sqlite_database_and_table_operations(data_client):
    _, sqlite, namespace = data_client
    db = sqlite.database("app", namespace=namespace)
    await db.create_database()
    assert await sqlite.list_databases(namespace=namespace) == ["app"]
    await db.create_table_from_data(
        name="tables", data=pa.table({"id": [1, 2], "label": ["a", "b"]})
    )
    assert await db.list_tables() == ["tables"]
    await db.insert(table="tables", records=pa.table({"id": [3], "label": ["c"]}))
    assert (await db.inspect(table="tables")).names == ["id", "label"]
    assert (
        await db.search(table="tables", where="id = ?", params=[3])
    ).to_pylist() == [{"id": 3, "label": "c"}]
    commands = [
        SqliteSqlCommand("UPDATE tables SET label=? WHERE id=?", ["d", 3]),
        SqliteSqlCommand("SELECT label FROM tables WHERE id=?", [3]),
    ]
    updated, query = await db.execute_sql_batch(commands=commands)
    assert updated.rows_affected == 1
    assert isinstance(query, SqliteSqlQuery)
    try:
        rows = [batch async for batch in sqlite.read_sql_query(query_id=query.query_id)]
        assert pa.concat_tables(rows).to_pylist() == [{"label": "d"}]
    finally:
        await sqlite.close_sql_query(query_id=query.query_id)
    with pytest.raises(RoomException, match="command 1 failed"):
        await db.execute_sql_batch(
            commands=[
                SqliteSqlCommand("UPDATE tables SET label='rollback' WHERE id=3"),
                SqliteSqlCommand("SELECT * FROM missing_table"),
            ]
        )
    assert await db.count(table="tables", where="label = ?", params=["d"]) == 1
    image = [
        chunk async for chunk in sqlite.backup(database="app", namespace=namespace)
    ]

    async def restore_source():
        for chunk in image:
            yield chunk

    await sqlite.restore(database="copy", namespace=namespace, source=restore_source())
    copy = sqlite.database("copy", namespace=namespace)
    assert await copy.count(table="tables", where="label = ?", params=["d"]) == 1
    await copy.drop_database()
    await db.drop_table(name="tables")
    assert await db.list_tables() == []
    await db.drop_database()


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("MESHAGENT_ROOM_DATA_BENCHMARK"),
    reason="optional local query benchmark",
)
@pytest.mark.parametrize("collection", ["datasets", "sqlite"])
async def test_query_transport_benchmark(room_data_endpoint, collection):
    endpoint, socket_url, token = room_data_endpoint
    protocol = WebSocketClientProtocol(url=socket_url, token=token)
    size = 100_000
    namespace = ["benchmark"]
    async with (
        Meshagent(base_url=endpoint) as meshagent,
        RoomClient(protocol_factory=protocol.create_factory()) as room,
    ):
        connection = dict(
            project_id="project", room_name="room", participant_token=token
        )
        if collection == "datasets":
            await room.datasets.create_table_from_data(
                name="events",
                namespace=namespace,
                data=pa.table(
                    {
                        "id": range(size),
                        "payload": [f"{row:0128d}" for row in range(size)],
                    }
                ),
            )
            options = {
                "query": "SELECT id, payload FROM events ORDER BY id",
                "namespace": namespace,
            }
        else:
            options = {
                "database": "benchmark",
                "namespace": namespace,
                "query": f"WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < {size - 1}) "
                "SELECT n AS id, printf('%0128d', n) AS payload FROM seq",
            }
        clients = (
            {
                "room": room.datasets,
                "http": meshagent.room(
                    project_id=connection["project_id"],
                    name=connection["room_name"],
                    participant_token=connection.get("participant_token"),
                ).datasets,
            }
            if collection == "datasets"
            else {
                "room": room.sqlite,
                "http": meshagent.room(
                    project_id=connection["project_id"],
                    name=connection["room_name"],
                    participant_token=connection.get("participant_token"),
                ).sqlite,
            }
        )
        timings = {"room": [], "http": []}
        for iteration in range(6):
            order = ("room", "http") if iteration % 2 == 0 else ("http", "room")
            results = {}
            for name in order:
                started = perf_counter()
                results[name] = await clients[name].sql(**options)
                elapsed = perf_counter() - started
                if iteration:
                    timings[name].append(elapsed * 1000)
            assert results["room"].num_rows == size
            assert results["room"].equals(results["http"])
        print(
            f"{collection} {size:,} rows, 5 warm runs, median Room Protocol {median(timings['room']):.1f} ms, median HTTP {median(timings['http']):.1f} ms"
        )
