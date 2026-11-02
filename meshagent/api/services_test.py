from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from aiohttp import WSServerHandshakeError
from contextlib import asynccontextmanager
import hashlib
import json
import jwt
import pytest
from unittest.mock import AsyncMock

from meshagent.api.services import ServiceHost, ServicePath


class _Portable:
    async def start(self, *, room) -> None:
        pass

    async def stop(self) -> None:
        pass


@pytest.mark.asyncio
async def test_service_host_passes_explicit_webhook_secret_to_path_host() -> None:
    host = ServiceHost(webhook_secret="explicit-secret")
    host._app = web.Application()

    path_host = host._create_host(ServicePath(path="/service", cls=_Portable))

    assert path_host._validate_webhook_secret is True
    assert path_host._webhook_secret == "explicit-secret"


@asynccontextmanager
async def _service_client(host):
    host._app = web.Application()
    path_host = host._create_host(ServicePath(path="/service", cls=_Portable))
    call = AsyncMock()
    path_host.on_call = call
    async with TestClient(TestServer(host._app)) as client:
        yield client, call, path_host


def _call_payload():
    return {
        "event": "room.call",
        "data": {
            "room_name": "room-1",
            "room_url": "ws://127.0.0.1/rooms/room-1",
            "token": "room-token",
            "arguments": {"message": "Hello, 世界"},
        },
    }


def _signature(payload, secret):
    digest = hashlib.sha256(json.dumps(payload).encode()).hexdigest()
    return "Bearer " + jwt.encode({"sha256": digest}, secret, algorithm="HS256")


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit", [None, "explicit-secret"])
@pytest.mark.parametrize("representation", ["body", "header"])
@pytest.mark.parametrize("signature", ["missing", "wrong", "tampered", "valid"])
async def test_service_host_authenticates_configured_secret(
    monkeypatch, explicit, representation, signature
):
    # Environment configuration may be installed between construction and start.
    monkeypatch.delenv("MESHAGENT_WEBHOOK_SECRET", raising=False)
    host = ServiceHost(webhook_secret=explicit)
    monkeypatch.setenv("MESHAGENT_WEBHOOK_SECRET", "environment-secret")
    secret = explicit if explicit is not None else "environment-secret"
    payload = _call_payload()
    headers = {"Content-Type": "application/json"}
    if signature != "missing":
        headers["Meshagent-Signature"] = _signature(
            payload, "wrong-secret" if signature == "wrong" else secret
        )
    if signature == "tampered":
        payload["data"]["token"] = "attacker-token"
    if representation == "header":
        headers["Meshagent-Webhook"] = json.dumps(payload)
        body = '{"event":"ignored-body"}'
    else:
        body = json.dumps(payload)
    async with _service_client(host) as (client, call, path_host):
        assert path_host._webhook_secret == secret
        response = await client.post("/service", data=body, headers=headers)
        assert response.status == (200 if signature == "valid" else 401)
        if signature == "valid":
            call.assert_awaited_once()
            assert call.call_args.args[0].arguments == {"message": "Hello, 世界"}
        else:
            call.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("signature", ["missing", "wrong", "tampered"])
async def test_service_host_rejects_unauthorized_websocket_before_upgrade(
    monkeypatch, signature
):
    monkeypatch.setenv("MESHAGENT_WEBHOOK_SECRET", "environment-secret")
    payload = _call_payload()
    headers = {}
    if signature != "missing":
        headers["Meshagent-Signature"] = _signature(
            payload, "wrong-secret" if signature == "wrong" else "environment-secret"
        )
    if signature == "tampered":
        payload["data"]["token"] = "attacker-token"
    headers["Meshagent-Webhook"] = json.dumps(payload)
    async with _service_client(ServiceHost()) as (client, call, _):
        with pytest.raises(WSServerHandshakeError) as error:
            await client.ws_connect("/service", headers=headers)
        assert error.value.status == 401
        call.assert_not_awaited()


@pytest.mark.asyncio
async def test_service_host_without_secret_preserves_unsigned_local_calls(monkeypatch):
    monkeypatch.delenv("MESHAGENT_WEBHOOK_SECRET", raising=False)
    async with _service_client(ServiceHost()) as (client, call, path_host):
        response = await client.post("/service", json=_call_payload())
        assert response.status == 200
        assert path_host._validate_webhook_secret is False
        call.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit", [None, ""])
async def test_service_host_empty_secret_still_requires_signature(
    monkeypatch,
    explicit,
):
    monkeypatch.setenv("MESHAGENT_WEBHOOK_SECRET", "")
    async with _service_client(ServiceHost(webhook_secret=explicit)) as (
        client,
        call,
        path_host,
    ):
        response = await client.post("/service", json=_call_payload())
        assert response.status == 401
        assert path_host._webhook_secret == ""
        call.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("representation", ["body", "header"])
@pytest.mark.parametrize("encoding", ["dart", "rust-unicode", "rust-float"])
async def test_service_host_accepts_transmitted_cross_language_signatures(
    monkeypatch, representation, encoding
):
    secret = "environment-secret-at-least-32-bytes"
    monkeypatch.setenv("MESHAGENT_WEBHOOK_SECRET", secret)
    payload = _call_payload()
    if encoding == "rust-unicode":
        payload["data"]["arguments"] = {"é": "value"}
    elif encoding == "rust-float":
        payload["data"]["arguments"] = {"number": 0.000001}
    text = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":") if encoding == "dart" else (", ", ": "),
    ).replace("1e-06", "1e-6")
    signature = "Bearer " + jwt.encode(
        {"sha256": hashlib.sha256(text.encode()).hexdigest()},
        secret,
        algorithm="HS256",
    )
    headers = {"Content-Type": "application/json", "Meshagent-Signature": signature}
    if representation == "header":
        headers["Meshagent-Webhook"] = text
    async with _service_client(ServiceHost()) as (client, call, _):
        response = await client.post(
            "/service", data=text if representation == "body" else "{}", headers=headers
        )
        assert response.status == 200
        assert call.call_args.args[0].arguments == payload["data"]["arguments"]

        # Authentication must follow the selected representation, not another
        # valid signed body when a tampered webhook header overrides it.
        headers["Meshagent-Webhook"] = text.replace("room-token", "attacker-token")
        response = await client.post("/service", data=text, headers=headers)
        assert response.status == 401
        assert call.await_count == 1


@pytest.mark.asyncio
async def test_service_host_preserves_canonical_signature_for_compact_body(monkeypatch):
    monkeypatch.setenv("MESHAGENT_WEBHOOK_SECRET", "environment-secret")
    payload = _call_payload()
    async with _service_client(ServiceHost()) as (client, call, _):
        response = await client.post(
            "/service",
            data=json.dumps(payload, separators=(",", ":")),
            headers={
                "Content-Type": "application/json",
                "Meshagent-Signature": _signature(payload, "environment-secret"),
            },
        )
        assert response.status == 200
        call.assert_awaited_once()
