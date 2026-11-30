# [Meshagent](https://www.meshagent.com)

## MeshAgent API

The ``meshagent.api`` is the foundation that all other packages build on. It includes foundational protocols, JWT authentication, room management, document sync, and more. 

### JWT Authentication
 MeshAgent uses **JSON Web Tokens (JWTs)** to authenticate participants. A token encodes who you are (participant name) and what you’re allowed to access (project ID, room name, role). The token is signed, so the server can verify it without storing any state.

```Python Python
from meshagent.api import ParticipantToken
token = ParticipantToken(
    name="alice",
    project_id="your-project-id",
    api_key_id="your-api-key-id",
)
token.add_room_grant(room_name="my-room", role="user")
jwt = token.to_jwt(token="your-api-secret")
```

### WebSocket Protocol
A WebSocket keeps a two-way connection open between your Python code and the Meshagent server. This allows instant messaging, file transfers, and document updates. ``WebSocketClientProtocol`` manages the underlying connection:

```Python Python
from meshagent.api import WebSocketClientProtocol
protocol = WebSocketClientProtocol(url=room_url, token=jwt)
async with protocol:
    # communication occurs over this protocol
```

Messages are encoded and decoded using a ``Protocol`` layer that is transport-agnostic.

### RoomClient
``RoomClient`` is the main entry point for interacting with a room. Once you pass in the protocol, the room becomes ready and you gain access to specialized sub-clients:

- ``messaging``: send or broadcast text/files.
- ``storage``: open or write files in the room.
- ``sync``: collaborate on structured documents.
- ``agents``: manage agent instances.
- ``queues``, ``datasets``, ``livekit``, and more.

### Queue HTTP callbacks

Request a restricted credential for a third-party service to send JSON into a queue:

```python
callback = await room.queues.create_webhook(name="crawl-results")
# Configure the service to POST to callback.url with:
headers = {"Authorization": "Bearer " + callback.token}
```

The router checks existing queue-send permission and supplies a public HTTPS URL
from its configured `MESHAGENT_API_URL`. The token permits sending to this queue
only, retains applicable revocation bindings, and inherits the source credential's
expiry. When the source has no expiration, the callback token has none either.
`callback.expires_at` is a Unix timestamp, or `None` when there is no expiration.
Delayed delivery after expiry is rejected; obtaining a new token
does not update one already held by an external service. Automatic setup requires
a bearer-authenticated room router connection and an updated router. The hosting
token is never forwarded to the external service.

### Document Runtime and Schemas
``SyncClient`` and the document runtime allow multiple participants to edit structured documents (defined by a ``MeshSchema``) with real-time updates propagated via WebSocket messages.

### WebhookServer
``WebhookServer`` can run in your own service to receive signed ``room.call`` handoffs from MeshAgent.

### Meshagent
Separate from rooms, ``Meshagent`` is a REST-based client for managing projects, API keys, and secrets. It is useful for administrative tasks.

### ServiceHost
``ServiceHost`` allows you to expose agents or tools as an HTTP service. The MeshAgent Server or CLI can invoke the service via webhook calls. The ``Servicehost`` spins up the agent or tool, connects it to the specified room, and manages its lifecycle until the call completes or is dismissed. This is how examples like the ChatBot or VoiceBot can be run locally and also enables you to deploy an agent as a MeshAgent Service using the same applicable service path once your agent or tool is ready. 

When a call to the agent or tool arrives through a webhook, the ``ServiceHost`` spawns that agent or tool and connects it to the requested room via the ``RoomClient`` and ``WebSocketClientProtocol``. The ``ServiceHost`` starts an HTTP servier and registers each path so that multiple agents or toolkits can be hosted.  

```Python Python
from meshagent.api.services import ServiceHost

service = ServiceHost() # port defaults to an available port if not assigned

@service.path("/chat")
class SimpleChatbot(ChatBot):
    ...
print(f"running on port {service.port}")
asyncio.run(service.run())
```

---
### Learn more about MeshAgent on our website or check out the docs for additional examples!

**Website**: [www.meshagent.com](https://www.meshagent.com/)

**Documentation**: [docs.meshagent.com](https://docs.meshagent.com/)

---

## Participant-token renewal

For expiring tokens, pass an async `token_provider` to `WebSocketClientProtocol` and use its `create_factory()` as the room's protocol factory. The callback runs before every handshake, including reconnects, and must return a non-empty token from a currently authorized issuer. Failures never reuse the old token.

```python
async def authorize():
    connection = await api.connect_room(project_id=project_id, room=room_name)
    return connection.jwt

protocol = WebSocketClientProtocol(url=room_url, token_provider=authorize)
async with RoomClient(protocol_factory=protocol.create_factory()) as room:
    ...
```

Here `api` uses a live account/session or authorized API key. A participant-token-only client cannot extend its own expiry. Keep the room URL and requested authorization target consistent.

Expiration and not-before checks remain enforced with no implicit clock skew. Renewal requires current authority; exchanging a participant token preserves its expiry and revocation bindings. See [participant token lifetime documentation](../meshagent-docs/rest_api/participant_tokens.mdx).
