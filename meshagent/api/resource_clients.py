"""REST clients bound to a room or managed agent."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator
from datetime import datetime
from functools import cached_property
from time import time
from typing import TYPE_CHECKING, Any, Dict, List, Literal
from urllib.parse import quote

import jwt
from pydantic import BaseModel, JsonValue

from meshagent.api.messaging import Content, ensure_content
from meshagent.api.room_data import RoomDataHttpBackend
from meshagent.api.room_server_client import DatasetsClient, SqliteClient
from meshagent.api.specs.service import ServiceSpec
from meshagent.api.toolkit_stream import check_toolkit_response, invoke_toolkit

if TYPE_CHECKING:
    from meshagent.api.client import (
        AgentConnectionInfo,
        Feed,
        FeedsPage,
        Mailbox,
        MailboxesPage,
        ManagedAgent,
        Meshagent,
        Room,
        RoomConnectionInfo,
        RoomLifecycleEvent,
        RoomSession,
        Route,
        RoutesPage,
        StorageVolume,
        RoomStatus,
    )
    from meshagent.api.files import TargetFilesClient
    from meshagent.api.managed_agents import ManagedAgentSpec
    from meshagent.api.specs.service import ScheduledTaskSpec
    from meshagent.api.storage_connections import (
        CreateStorageConnection,
        StorageConnection,
        UpdateStorageConnection,
    )


class RoomIapSession(BaseModel):
    id: str
    user_id: str
    email: str
    client_type: str
    created_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None
    first_name: str | None = None
    last_name: str | None = None
    client_name: str | None = None
    operating_system: str | None = None
    device_class: str | None = None
    friendly_name: str | None = None
    city: str | None = None
    region: str | None = None
    country_code: str | None = None


class RoomServicesPage(BaseModel):
    services: list[ServiceSpec]
    total: int = 0


class RoomToolkitToolDescription(BaseModel):
    name: str
    description: str
    input_schema: dict[str, JsonValue]


class RoomToolkitDescription(BaseModel):
    name: str
    description: str
    tools: list[RoomToolkitToolDescription]


class _RoomToolkitsResponse(BaseModel):
    toolkits: list[RoomToolkitDescription]


def _component(value: str) -> str:
    if not value or value in {".", ".."}:
        raise ValueError("A valid resource name is required")
    return quote(value, safe="")


class RoomRestClient:
    def __init__(
        self,
        client: Meshagent,
        name: str | None,
        project_id: str | None,
        participant_token: str | None,
    ):
        if (project_id is None) != (name is None) or project_id == "" or name == "":
            raise ValueError("Provide both a project ID and a room name, or omit both")
        self._client = client
        self._name = name
        self._project_id = project_id
        self._participant_token = participant_token
        self._connection_token: tuple[str, float, str | None] | None = None
        self._connection_lock = asyncio.Lock()
        self._root = (
            f"{client.base_url}/.well-known/meshagent/room"
            if project_id is None or name is None
            else f"{client.base_url}/projects/{_component(project_id)}/rooms/{_component(name)}"
        )

    @property
    def name(self) -> str | None:
        return self._name

    @property
    def project_id(self) -> str | None:
        return self._project_id

    def _named(self) -> tuple[str, str]:
        if self.project_id is None or self.name is None:
            raise ValueError(
                "This operation requires a named room on the MeshAgent API"
            )
        return self.project_id, self.name

    @cached_property
    def files(self) -> TargetFilesClient:
        if self.project_id is None:
            return self._client._files._for_site("room")
        project_id, name = self._named()
        return self._client._files.for_room(project_id=project_id, room_name=name)

    @cached_property
    def datasets(self) -> DatasetsClient:
        return DatasetsClient(backend=self._data_backend())

    @cached_property
    def sqlite(self) -> SqliteClient:
        return SqliteClient(backend=self._data_backend())

    def _data_backend(self) -> RoomDataHttpBackend:
        return RoomDataHttpBackend(
            room_url=self._root,
            credential=self._data_credential,
            session=self._client._session,
            consistency=self._client.consistency,
        )

    def _data_credential(self) -> str | None:
        if self._participant_token is not None or self.project_id is None:
            return self._participant_token
        return self._client.token

    async def get(self) -> Room:
        project_id, name = self._named()
        return await self._client.get_room(project_id=project_id, name=name)

    async def status(self) -> RoomStatus:
        project_id, name = self._named()
        return await self._client.get_room_status(project_id=project_id, name=name)

    async def update(
        self,
        *,
        name: str | None = None,
        metadata: dict[str, Any] | None = None,
        annotations: dict[str, str] | None = None,
        enabled: bool | None = None,
    ) -> None:
        project_id, current_name = self._named()
        room = await self.get()
        await self._client.update_room(
            project_id=project_id,
            room_id=room.id,
            name=current_name if name is None else name,
            metadata=metadata,
            annotations=annotations,
            enabled=enabled,
        )

    async def delete(self) -> None:
        project_id, _ = self._named()
        await self._client.delete_room(
            project_id=project_id, room_id=(await self.get()).id
        )

    async def connect(
        self, *, email: str | None = None, client: str | None = None
    ) -> RoomConnectionInfo:
        project_id, name = self._named()
        return await self._client.connect_room(
            project_id=project_id, room=name, email=email, client=client
        )

    async def list_sessions(self, *, limit: int = 25) -> list[RoomSession]:
        project_id, resource_name = self._named()
        return await self._client.list_recent_room_sessions(
            project_id=project_id, room_name=resource_name, limit=limit
        )

    async def list_iap_sessions(self) -> list[RoomIapSession]:
        project_id, name = self._named()
        url = f"{self._client.base_url}/accounts/projects/{_component(project_id)}/rooms/{_component(name)}/iap-sessions"
        async with self._client._session.get(
            url, headers=self._client._get_headers()
        ) as response:
            await self._client._raise_for_status(response)
            return [
                RoomIapSession.model_validate(item)
                for item in (await response.json())["sessions"]
            ]

    async def revoke_iap_session(self, session_id: str) -> None:
        project_id, name = self._named()
        url = f"{self._client.base_url}/accounts/projects/{_component(project_id)}/rooms/{_component(name)}/iap-sessions/{_component(session_id)}"
        async with self._client._session.delete(
            url, headers=self._client._get_headers()
        ) as response:
            await self._client._raise_for_status(response)

    async def list_events(self, *, limit: int = 100) -> list[RoomLifecycleEvent]:
        project_id, resource_name = self._named()
        return await self._client.list_room_events(
            project_id=project_id, name=resource_name, limit=limit
        )

    async def list_mailboxes(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> List[Mailbox]:
        project_id, resource_name = self._named()
        return await self._client.list_room_mailboxes(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_mailboxes_page(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> MailboxesPage:
        project_id, resource_name = self._named()
        return await self._client.list_room_mailboxes_page(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_routes(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> List[Route]:
        project_id, resource_name = self._named()
        return await self._client.list_room_routes(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_routes_page(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> RoutesPage:
        project_id, resource_name = self._named()
        return await self._client.list_room_routes_page(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_feeds(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> List[Feed]:
        project_id, resource_name = self._named()
        return await self._client.list_room_feeds(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_feeds_page(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> FeedsPage:
        project_id, resource_name = self._named()
        return await self._client.list_room_feeds_page(
            project_id=project_id,
            room_name=resource_name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def create_service(self, *, service: ServiceSpec) -> str:
        project_id, resource_name = self._named()
        return await self._client.create_room_service(
            project_id=project_id, room_name=resource_name, service=service
        )

    async def update_service(self, *, service_id: str, service: ServiceSpec) -> None:
        project_id, resource_name = self._named()
        return await self._client.update_room_service(
            project_id=project_id,
            room_name=resource_name,
            service_id=service_id,
            service=service,
        )

    async def create_service_from_template(
        self, *, template: str, values: Dict[str, str]
    ) -> ServiceSpec:
        project_id, resource_name = self._named()
        return await self._client.create_room_service_from_template(
            project_id=project_id,
            room_name=resource_name,
            template=template,
            values=values,
        )

    async def update_service_from_template(
        self, *, service_id: str, template: str, values: Dict[str, str]
    ) -> ServiceSpec:
        project_id, resource_name = self._named()
        return await self._client.update_room_service_from_template(
            project_id=project_id,
            room_name=resource_name,
            service_id=service_id,
            template=template,
            values=values,
        )

    async def get_service(self, *, service_id: str) -> ServiceSpec:
        project_id, resource_name = self._named()
        return await self._client.get_room_service(
            project_id=project_id, room_name=resource_name, service_id=service_id
        )

    async def get_service_by_name(self, *, service_name: str) -> ServiceSpec:
        project_id, resource_name = self._named()
        return await self._client.get_room_service_by_name(
            project_id=project_id, room_name=resource_name, service_name=service_name
        )

    async def list_services(self) -> List[ServiceSpec]:
        project_id, resource_name = self._named()
        return await self._client.list_room_services(
            project_id=project_id, room_name=resource_name
        )

    async def list_services_page(
        self, *, count: int = 100, offset: int = 0
    ) -> RoomServicesPage:
        project_id, name = self._named()
        url = f"{self._client.base_url}/accounts/projects/{_component(project_id)}/rooms/{_component(name)}/services"
        async with self._client._session.get(
            url,
            headers=self._client._get_headers(),
            params={"count": str(count), "offset": str(offset)},
        ) as response:
            await self._client._raise_for_status(response)
            return await self._client._read_model(response, RoomServicesPage)

    async def delete_service(self, *, service_id: str) -> None:
        project_id, resource_name = self._named()
        return await self._client.delete_room_service(
            project_id=project_id, room_name=resource_name, service_id=service_id
        )

    async def list_service_telemetry(
        self, *, service_id: str, signal: Literal["logs", "traces", "metrics"]
    ) -> list[dict[str, Any]]:
        project_id, resource_name = self._named()
        return await self._client.list_service_telemetry(
            project_id=project_id,
            service_id=service_id,
            signal=signal,
            room_name=resource_name,
        )

    async def list_storage_connections(self) -> list[StorageConnection]:
        project_id, resource_name = self._named()
        return await self._client.list_room_storage_connections(
            project_id=project_id, room=resource_name
        )

    async def create_storage_connection(
        self, *, connection: CreateStorageConnection
    ) -> StorageConnection:
        project_id, resource_name = self._named()
        return await self._client.create_room_storage_connection(
            project_id=project_id, room=resource_name, connection=connection
        )

    async def update_storage_connection(
        self, *, connection_id: str, connection: UpdateStorageConnection
    ) -> StorageConnection:
        project_id, resource_name = self._named()
        return await self._client.update_room_storage_connection(
            project_id=project_id,
            room=resource_name,
            connection_id=connection_id,
            connection=connection,
        )

    async def delete_storage_connection(self, *, connection_id: str) -> None:
        project_id, resource_name = self._named()
        return await self._client.delete_room_storage_connection(
            project_id=project_id, room=resource_name, connection_id=connection_id
        )

    async def list_volumes(self) -> list[StorageVolume]:
        project_id, resource_name = self._named()
        return await self._client.list_room_volumes(
            project_id=project_id, room=resource_name
        )

    async def create_volume(
        self,
        *,
        name: str,
        description: str = "",
        metadata: dict[str, JsonValue] | None = None,
        storage_class: Literal["standard", "juice", "zerofs"] = "standard",
        max_size_mb: int | None = None,
        annotations: dict[str, str] | None = None,
    ) -> StorageVolume:
        project_id, resource_name = self._named()
        return await self._client.create_room_volume(
            project_id=project_id,
            room=resource_name,
            name=name,
            description=description,
            metadata=metadata,
            storage_class=storage_class,
            max_size_mb=max_size_mb,
            annotations=annotations,
        )

    async def delete_volume(self, *, volume_id: str) -> StorageVolume:
        project_id, resource_name = self._named()
        return await self._client.delete_room_volume(
            project_id=project_id, room=resource_name, volume_id=volume_id
        )

    async def expand_volume(self, *, volume_id: str, max_size_mb: int) -> StorageVolume:
        project_id, resource_name = self._named()
        return await self._client.expand_room_volume(
            project_id=project_id,
            room=resource_name,
            volume_id=volume_id,
            max_size_mb=max_size_mb,
        )

    async def create_scheduled_task(
        self, *, spec: ScheduledTaskSpec | dict[str, Any]
    ) -> str:
        project_id, resource_name = self._named()
        return await self._client.create_scheduled_task(
            project_id=project_id, room_name=resource_name, spec=spec
        )

    async def _participant_credential(self) -> str | None:
        if self._participant_token is not None or self.project_id is None:
            return self._participant_token
        async with self._connection_lock:
            account_token = self._client.token
            if (
                self._connection_token is not None
                and self._connection_token[1] > time() + 15
                and self._connection_token[2] == account_token
            ):
                return self._connection_token[0]
            token = (await self.connect()).jwt
            # The claims are only used to schedule refresh. The router verifies the JWT.
            try:
                expiry = jwt.decode(token, options={"verify_signature": False}).get(
                    "exp"
                )
            except jwt.DecodeError:
                expiry = None
            if isinstance(expiry, (int, float)):
                self._connection_token = (token, expiry, account_token)
            return token

    def toolkit(self, name: str) -> RoomToolkitRestClient:
        return RoomToolkitRestClient(self, name)

    def queue(self, name: str) -> RoomQueueRestClient:
        return RoomQueueRestClient(self, name)

    def _toolkit_credential(self) -> str | None:
        if self._participant_token is not None or self.project_id is None:
            return self._participant_token
        return self._client.token

    async def list_toolkits(self) -> list[RoomToolkitDescription]:
        headers = self._client._get_consistency_headers()
        if (token := self._toolkit_credential()) is not None:
            headers["Authorization"] = f"Bearer {token}"
        async with self._client._session.get(
            f"{self._root}/toolkits", headers=headers, allow_redirects=False
        ) as response:
            await check_toolkit_response(response)
            return (
                await self._client._read_model(response, _RoomToolkitsResponse)
            ).toolkits


class RoomToolkitRestClient:
    def __init__(self, room: RoomRestClient, name: str):
        self._room = room
        self._root = f"{room._root}/toolkits/{_component(name)}/tools"

    async def invoke(
        self,
        tool: str,
        input: Content | AsyncIterable[Content] | dict | str | None = None,
        *,
        transport: Literal["http", "sse", "websocket"] | None = None,
        debug: bool = False,
    ) -> Content | AsyncIterator[Content]:
        """Invoke a deployed tool without opening a room protocol session."""
        tool_input = (
            input if isinstance(input, AsyncIterable) else ensure_content(input)
        )
        websocket = transport == "websocket" or (
            transport is None and isinstance(tool_input, AsyncIterable)
        )
        return await invoke_toolkit(
            self._room._client,
            f"{self._root}/{_component(tool)}",
            self._room._toolkit_credential(),
            tool_input,
            websocket=websocket,
            native_http=transport == "http",
            debug=debug,
        )


class RoomQueueRestClient:
    def __init__(self, room: RoomRestClient, name: str):
        self._room = room
        self._url = f"{room._root}/queues/{_component(name)}"

    async def send(self, message: dict[str, JsonValue]) -> None:
        client = self._room._client
        headers = client._get_consistency_headers()
        if (token := await self._room._participant_credential()) is not None:
            headers["Authorization"] = f"Bearer {token}"
        async with client._session.post(
            self._url, json=message, headers=headers, allow_redirects=False
        ) as response:
            await client._raise_for_status(response)


class ManagedAgentRestClient:
    def __init__(self, client: Meshagent, name: str | None, project_id: str | None):
        if (project_id is None) != (name is None) or project_id == "" or name == "":
            raise ValueError(
                "Provide both a project ID and an agent name, or omit both"
            )
        self._client = client
        self._name = name
        self._project_id = project_id

    @property
    def name(self) -> str | None:
        return self._name

    @property
    def project_id(self) -> str | None:
        return self._project_id

    def _named(self) -> tuple[str, str]:
        if self.project_id is None or self.name is None:
            raise ValueError(
                "This operation requires a named agent on the MeshAgent API"
            )
        return self.project_id, self.name

    @cached_property
    def files(self) -> TargetFilesClient:
        if self.project_id is None:
            return self._client._files._for_site("agent")
        project_id, name = self._named()
        return self._client._files.for_agent(project_id=project_id, agent_name=name)

    async def get(self) -> ManagedAgent:
        project_id, name = self._named()
        return await self._client.get_agent(project_id=project_id, name=name)

    async def update(self, configuration: ManagedAgentSpec) -> None:
        project_id, _ = self._named()
        await self._client.update_agent(
            project_id=project_id,
            agent_id=(await self.get()).id,
            configuration=configuration,
        )

    async def delete(self) -> None:
        project_id, _ = self._named()
        await self._client.delete_agent(
            project_id=project_id, agent_id=(await self.get()).id
        )

    async def connect(self, *, email: str | None = None) -> AgentConnectionInfo:
        project_id, name = self._named()
        return await self._client.connect_agent(
            project_id=project_id, agent=name, email=email
        )

    async def list_sessions(self, *, limit: int = 25) -> list[RoomSession]:
        project_id, resource_name = self._named()
        return await self._client.list_recent_single_agent_sessions(
            project_id=project_id, agent_name=resource_name, limit=limit
        )

    async def list_routes_page(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> RoutesPage:
        project_id, name = self._named()
        return await self._client._list_target_routes_page(
            project_id=project_id,
            collection="agents",
            name=name,
            count=count,
            offset=offset,
            filter=filter,
        )

    async def list_routes(
        self, *, count: int = 100, offset: int = 0, filter: str | None = None
    ) -> list[Route]:
        return (
            await self.list_routes_page(count=count, offset=offset, filter=filter)
        ).routes
