import json
import asyncio

from typing import Literal, Optional

import logging
import signal
from aiohttp import web
import os
import hashlib
import jwt
from pydantic import BaseModel, ConfigDict, ValidationError

from meshagent.api.room_server_client import RoomClient

from meshagent.api.websocket_protocol import (
    WebSocketServerProtocol,
    resolve_websocket_heartbeat,
)

logger = logging.getLogger("webhooks")


class CallEventData(BaseModel):
    model_config = ConfigDict(extra="ignore")

    room_name: str
    room_url: str
    token: str
    arguments: Optional[dict] = None


class CallWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event: Literal["room.call"]
    data: CallEventData


class RoomStartedEventData(BaseModel):
    model_config = ConfigDict(extra="ignore")

    room_name: str
    room_url: str


class RoomStartedWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event: Literal["room.started"]
    data: RoomStartedEventData


class RoomEndedEventData(BaseModel):
    model_config = ConfigDict(extra="ignore")

    room_name: str


class RoomEndedWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event: Literal["room.ended"]
    data: RoomEndedEventData


class RoomStartedEvent:
    def __init__(self, *, room_name: str, room_url: str):
        self.room_name = room_name
        self.room_url = room_url


class RoomEndedEvent:
    def __init__(self, *, room_name: str):
        self.room_name = room_name


class CallEvent:
    def __init__(
        self,
        *,
        room_name: str,
        room_url: str,
        token: str,
        arguments: Optional[dict] = None,
    ):
        self.room_name = room_name
        self.room_url = room_url
        self.token = token
        self.arguments = arguments


class WebhookServer:
    def __init__(
        self,
        *,
        host: Optional[str] = None,
        port: Optional[int] = None,
        webhook_secret: Optional[str] = None,
        app: Optional[web.Application] = None,
        path: Optional[str] = None,
        validate_webhook_secret: Optional[bool] = None,
    ):
        self._supports_websockets = True
        if validate_webhook_secret is None:
            validate_webhook_secret = True

        if host is None:
            host = "0.0.0.0"

        if port is None:
            port_env = os.environ.get("MESHAGENT_PORT", None)
            if port_env is None:
                port = 8080
            else:
                port = int(port_env)

        self._host = host
        self._port = port

        if app is None:
            self._shared = False
            app = web.Application()
        else:
            self._shared = True

        if path is None:
            path = "/webhook"

        self._path = path

        self._app = app
        self._runner = None
        self._site = None

        self._validate_webhook_secret = validate_webhook_secret

        if webhook_secret is None:
            webhook_secret = os.getenv("MESHAGENT_WEBHOOK_SECRET")

        self._webhook_secret = webhook_secret

        self.add_routes(self._app)

    @property
    def app(self):
        return self._app

    def add_routes(self, app: web.Application) -> None:
        # add a root request handler, many serverless servers will require this
        if not self._shared:
            app.router.add_get("/", self._liveness_check_request)

        if self._supports_websockets:
            app.router.add_get(self._path, self._webhook_request)

        app.router.add_post(self._path, self._webhook_request)

    async def _liveness_check_request(self, request: web.Request):
        return web.json_response({"ok": True})

    async def _webhook_request(self, request: web.Request):
        logger.info(
            f"received request {request.url} {request.method}, upgrade: {request.headers.get('Connection', None)}"
        )
        try:
            req: dict = {}
            raw_payload: bytes | None = None

            if request.headers.get("Meshagent-Webhook", None) is None:
                if request.headers.get("Content-Type", "").startswith(
                    "application/json"
                ):
                    raw_payload = await request.read()
                    req = await request.json()

            else:
                webhook_header = request.headers["Meshagent-Webhook"]
                raw_payload = webhook_header.encode()
                req = json.loads(webhook_header)

            if not isinstance(req, dict):
                raise web.HTTPBadRequest(reason="invalid request body")

            event = req.get("event", None)
            data = req.get("data", None)

            if self._validate_webhook_secret:
                authorization = request.headers.get("Meshagent-Signature")
                if authorization is None:
                    logger.debug("missing authorization header")
                    raise web.HTTPUnauthorized(reason="missing signature")

                if not authorization.startswith("Bearer "):
                    logger.debug("authorization header missing bearer")
                    raise web.HTTPUnauthorized(reason="missing signature")

                raw_jwt = authorization.removeprefix("Bearer ")

                try:
                    decoded_jwt: dict = jwt.decode(
                        raw_jwt, key=self._webhook_secret, algorithms=["HS256"]
                    )
                except jwt.exceptions.PyJWTError as e:
                    logger.warning("invalid jwt", exc_info=e)
                    raise web.HTTPUnauthorized(reason="invalid jwt")

                sha256 = decoded_jwt["sha256"]

                payload = json.dumps(req)
                hash = hashlib.sha256(payload.encode())

                # Senders sign the selected body/header bytes. Also retain
                # canonical JSON verification for existing Python callers.
                raw_hash = (
                    hashlib.sha256(raw_payload).hexdigest()
                    if raw_payload is not None
                    else None
                )
                if hash.hexdigest() != sha256 and (
                    raw_payload is None or raw_hash != sha256
                ):
                    logger.debug("bad digest")
                    raise web.HTTPUnauthorized(
                        reason="signature does not match payload"
                    )

            if (
                request.headers.get("Upgrade", None) is not None
                and self._supports_websockets
            ):
                if event != "room.call":
                    logger.warning(f"received invalid event on websocket {req}")

                    raise web.HTTPBadRequest()
                try:
                    call_payload = CallWebhookPayload.model_validate(req)
                except ValidationError as e:
                    raise web.HTTPBadRequest(reason="invalid request body") from e

                ws = web.WebSocketResponse(
                    heartbeat=resolve_websocket_heartbeat(),
                )
                await ws.prepare(request)

                async with RoomClient(
                    protocol_factory=WebSocketServerProtocol(
                        socket=ws,
                        token=call_payload.data.token,
                        url=call_payload.data.room_url,
                    ).create_factory()
                ) as room:
                    await self.on_call_answered(room=room)

                    logger.debug("connected to room")
                    await room.protocol.wait_for_close()

                return ws

            else:
                logger.debug(f"received webhook event={event} data={data}")
                await self.on_webhook(payload=req)

                return web.json_response({"ok": True})

        except asyncio.CancelledError:
            raise

        except Exception as ex:
            logger.error("unable to establish connection to agent %s", ex, exc_info=ex)
            raise

    async def on_webhook(self, *, payload: dict):
        event = payload["event"]

        if event == "room.started":
            parsed = RoomStartedWebhookPayload.model_validate(payload)
            await self.on_room_started(
                RoomStartedEvent(
                    room_name=parsed.data.room_name,
                    room_url=parsed.data.room_url,
                )
            )

        elif event == "room.ended":
            parsed = RoomEndedWebhookPayload.model_validate(payload)
            await self.on_room_ended(RoomEndedEvent(room_name=parsed.data.room_name))

        elif event == "room.call":
            parsed = CallWebhookPayload.model_validate(payload)
            await self.on_call(
                CallEvent(
                    room_name=parsed.data.room_name,
                    room_url=parsed.data.room_url,
                    token=parsed.data.token,
                    arguments=parsed.data.arguments,
                )
            )

    async def on_room_started(self, event: RoomStartedEvent):
        pass

    async def on_room_ended(self, event: RoomEndedEvent):
        pass

    async def on_call(self, event: CallEvent):
        pass

    async def on_call_answered(self, room: RoomClient):
        pass

    async def __aenter__(self):
        if not self._shared:
            self._runner = web.AppRunner(self._app, access_log=None)

            await self._runner.setup()

            logger.info(f"starting webhook server on {self._host}:{self._port}")

            self._site = web.TCPSite(self._runner, self._host, self._port)
            await self._site.start()

        return self

    async def __aexit__(self, exc_type, exc, tb):
        if not self._shared:
            await self._site.stop()
            await self._runner.cleanup()

    async def start(self):
        await self.__aenter__()

    async def stop(self):
        await self.__aexit__(None, None, None)

    async def run(self):
        await self.__aenter__()
        try:
            term = asyncio.Future()

            def clean_termination(signal, frame):
                term.set_result(True)

            signal.signal(signal.SIGTERM, clean_termination)
            signal.signal(signal.SIGABRT, clean_termination)

            await term

        finally:
            await self.__aexit__(None, None, None)
