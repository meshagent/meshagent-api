import time

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from meshagent.api import RoomClient, RoomException, WebSocketClientProtocol


@pytest.mark.asyncio
@pytest.mark.parametrize("source_ttl", [None, 7200])
async def test_queue_webhook_exchange_accepts_source_expiry_or_none(source_ttl):
    expires_at = int(time.time()) + source_ttl if source_ttl is not None else None

    async def exchange(request):
        assert request.headers["Authorization"] == "Bearer ambient-secret"
        return web.json_response(
            {
                "url": "https://public.test/queue",
                "token": "dedicated",
                "expires_at": expires_at,
            }
        )

    app = web.Application()
    app.router.add_post("/rooms/room/queues/pages/webhook", exchange)
    async with TestServer(app) as server:
        room = RoomClient(
            protocol_factory=WebSocketClientProtocol(
                url=str(server.make_url("/rooms/room")), token="ambient-secret"
            ).create_factory()
        )
        room._room_name = "room"
        webhook = await room.queues.create_webhook(name="pages")
        assert webhook.expires_at == expires_at
        assert webhook.token == "dedicated"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "redirect",
        "unsupported",
        "ambient-token",
        "expired",
        "http-callback",
        "malformed",
    ],
)
async def test_queue_webhook_exchange_does_not_leak_or_fall_back(case):
    requests = []

    async def exchange(request):
        requests.append(request)
        assert request.headers["Authorization"] == "Bearer ambient-secret"
        assert not request.query
        if case == "redirect":
            raise web.HTTPTemporaryRedirect(location="/capture")
        if case == "unsupported":
            raise web.HTTPNotFound()
        if case == "malformed":
            return web.json_response({"token": "incomplete"})
        return web.json_response(
            {
                "url": ("http" if case == "http-callback" else "https")
                + "://public.test/queue",
                "token": "ambient-secret" if case == "ambient-token" else "dedicated",
                "expires_at": int(time.time()) + (-1 if case == "expired" else 60),
            }
        )

    async def capture(request):
        pytest.fail("Exchange followed a redirect with the hosting credential")

    app = web.Application()
    app.router.add_post("/rooms/room/queues/pages/webhook", exchange)
    app.router.add_post("/capture", capture)
    async with TestServer(app) as server:
        room = RoomClient(
            protocol_factory=WebSocketClientProtocol(
                url=str(server.make_url("/rooms/room?v=0.56.2&token=not-to-forward")),
                token="ambient-secret",
            ).create_factory()
        )
        room._room_name = "room"
        with pytest.raises(RoomException, match="webhook"):
            await room.queues.create_webhook(name="pages")
    assert len(requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("queue", ["", ".", "..", "a\nb", "a\x00b"])
async def test_queue_webhook_invalid_name_never_connects(queue):
    room = RoomClient(
        protocol_factory=WebSocketClientProtocol(
            url="wss://unused.test/rooms/room", token="ambient-secret"
        ).create_factory()
    )
    room._room_name = "room"
    with pytest.raises(RoomException, match="queue name"):
        await room.queues.create_webhook(name=queue)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url,token",
    [
        ("wss://unused.test/rooms/room", None),
        ("wss://unused.test/rooms/other", "secret"),
        ("wss://unused.test/.well-known/meshagent/room/connect", "secret"),
    ],
)
async def test_queue_webhook_requires_known_authenticated_room_endpoint(url, token):
    room = RoomClient(
        protocol_factory=WebSocketClientProtocol(url=url, token=token).create_factory()
    )
    room._room_name = "room"
    with pytest.raises(RoomException, match="webhook"):
        await room.queues.create_webhook(name="pages")
