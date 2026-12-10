import re

import pytest
from pydantic import ValidationError

from meshagent.api.agent_content import (
    AgentFileContent,
    AgentTextContent,
)
from meshagent.api.room_ports import ROOM_INTERNAL_API_PORT
from meshagent.api.specs.service import (
    ANNOTATION_SCRIPTING_MEMORY_LIMIT,
    ANNOTATION_SCRIPTING_TIMEOUT,
    EnvironmentVariable,
    PortSpec,
    RouteContentSpec,
    RouteCorsRule,
    RoutePathSpec,
    RouteSpec,
    SecretValue,
    ServiceFileSpec,
    ServiceRunAs,
    ServiceSpec,
    ServiceTemplateSpec,
    ToolkitExecutionLimits,
)


@pytest.mark.parametrize("scopes", ["*", ["*"], [], ["secrets:read"]])
def test_service_run_as_scopes_preserve_explicit_limits(scopes):
    identity = ServiceRunAs.model_validate(
        {"email": "worker@example.test", "scopes": scopes}
    )
    if identity.scopes == ["*"]:
        assert "llm:invoke" in identity.effective_scopes()
        assert "rooms:read" in identity.effective_scopes()
        assert "project/*" not in identity.effective_scopes()
    else:
        assert identity.effective_scopes() == tuple(scopes)


def test_toolkit_service_manifest_round_trips_as_typed_tools():
    service = ServiceSpec.from_yaml("""
version: v1
kind: Service
metadata:
  name: helpers
toolkit:
  run_as:
    email: runtime@example.test
    scopes: [secrets:read]
  environment:
    - name: APP_SECRET
      secret: {id: secret-1}
  tools:
    - type: python
      name: echo
      input_schema: {type: object, properties: {}, required: [], additionalProperties: false}
      source: |
        async def echo(args):
            return None
""")
    payload = service.model_dump(mode="json", exclude_none=True)
    assert ServiceSpec.model_validate(payload) == service
    assert ToolkitExecutionLimits.from_annotations(service.metadata.annotations) == (
        256 * 1024 * 1024,
        120,
    )
    payload["metadata"]["annotations"] = {
        ANNOTATION_SCRIPTING_MEMORY_LIMIT: "256MB",
        ANNOTATION_SCRIPTING_TIMEOUT: "15s",
    }
    configured = ServiceSpec.model_validate(payload)
    assert ToolkitExecutionLimits.from_annotations(configured.metadata.annotations) == (
        256 * 1024 * 1024,
        15,
    )
    for key, value in [
        (ANNOTATION_SCRIPTING_MEMORY_LIMIT, "257MiB"),
        (ANNOTATION_SCRIPTING_MEMORY_LIMIT, "0"),
        (ANNOTATION_SCRIPTING_TIMEOUT, "121s"),
        (ANNOTATION_SCRIPTING_TIMEOUT, "0"),
    ]:
        with pytest.raises(ValidationError, match=re.escape(key)):
            ServiceSpec.model_validate(
                {
                    **payload,
                    "metadata": {"name": "helpers", "annotations": {key: value}},
                }
            )
    assert "runtime" not in payload["toolkit"]
    assert service.toolkit.tools[0].type == "python"
    assert service.toolkit.environment[0].secret.id == "secret-1"
    with pytest.raises(ValidationError, match="cannot also specify"):
        ServiceSpec.model_validate(
            {**payload, "container": {"image": "external/example"}}
        )
    with pytest.raises(ValidationError, match="duplicate Python tool name"):
        definition = payload["toolkit"]
        ServiceSpec.model_validate(
            {**payload, "toolkit": {**definition, "tools": 2 * definition["tools"]}}
        )


def test_route_content_spec_round_trips_website_options() -> None:
    path = RoutePathSpec(
        path="/docs",
        targetContent=RouteContentSpec(
            subpath="sites/docs",
            notFound="/errors/404.html",
            index=True,
            iap=True,
            cors=[
                RouteCorsRule(
                    allowedOrigins=["https://app.example.com"],
                    allowedMethods=["get", "head"],
                    allowedHeaders=["Authorization"],
                    exposeHeaders=["ETag"],
                    maxAgeSeconds=600,
                    allowCredentials=True,
                )
            ],
        ),
    )

    payload = path.model_dump(mode="json")
    restored = RoutePathSpec.model_validate(payload)

    assert "targetPort" not in payload
    assert payload["targetContent"]["compression"] == "brotli"
    assert restored.targetContent is not None
    assert restored.targetContent.subpath == "sites/docs"
    assert restored.targetContent.notFound == "errors/404.html"
    assert restored.targetContent.index is True
    assert restored.targetContent.iap is True
    assert restored.targetContent.cors[0].allowedMethods == ["GET", "HEAD"]


def test_route_path_requires_exactly_one_target() -> None:
    with pytest.raises(ValidationError, match="exactly one"):
        RoutePathSpec()

    with pytest.raises(ValidationError, match="exactly one"):
        RoutePathSpec(
            targetPort=8080,
            targetContent=RouteContentSpec(subpath="public"),
        )


def test_route_service_unavailable_is_normalized() -> None:
    path = RoutePathSpec(
        targetPort="web",
        unavailable="/errors/unavailable.html",
    )

    assert path.unavailable == "errors/unavailable.html"
    assert path.model_dump(mode="json")["unavailable"] == "errors/unavailable.html"

    with pytest.raises(ValidationError, match="only for service paths"):
        RoutePathSpec(
            targetContent=RouteContentSpec(subpath="public"),
            unavailable="unavailable.html",
        )


def test_route_content_cors_rejects_credentialed_wildcard() -> None:
    with pytest.raises(ValidationError, match="wildcard origins"):
        RouteCorsRule(allowedOrigins=["*"], allowCredentials=True)


def test_service_spec_channels_round_trip_from_yaml() -> None:
    yaml_spec = """
version: v1
kind: Service
metadata:
  name: channel-service
files:
  - path: /agents/agent-1/heartbeat.md
    text: Review recent room activity before acting.
agents:
  - name: agent-1
    description: Handles requests
    annotations:
      role: support
    email:
      address: assistant@example.com
      public: true
    channels:
      email:
        - address: support@example.com
          private: false
          annotations:
            label: inbox
      messaging:
        - prompts:
            - name: welcome
              prompt: Hello there
      queue:
        - queue: jobs
          threading_mode: default-new
          message_schema:
            type: object
            properties:
              task:
                type: string
      toolkit:
        - name: helper-tools
    heartbeat:
      queue: heartbeats
      thread_id: /agents/agent-1/threads/heartbeats/{YYYY}/{MM}/{DD}/{HH}/{mm}/heartbeat.thread
      prompt:
        - type: file
          url: room:///agents/agent-1/heartbeat.md
        - type: text
          text: Review the pending room activity
        - type: file
          url: room:///docs/today.md
      minutes: 60
container:
  image: meshagent/example
"""

    service = ServiceSpec.from_yaml(yaml_spec)
    payload = service.model_dump(mode="json", exclude_none=True)
    restored = ServiceSpec.model_validate(payload)

    assert restored.agents is not None
    assert restored.agents[0].channels is not None
    assert restored.agents[0].email is not None
    assert restored.agents[0].email.address == "assistant@example.com"
    assert restored.agents[0].email.public is True
    assert restored.agents[0].channels.email is not None
    assert restored.agents[0].channels.email[0].address == "support@example.com"
    assert restored.agents[0].channels.email[0].private is False
    assert restored.agents[0].channels.messaging is not None
    assert (
        payload["agents"][0]["channels"]["messaging"][0]["protocol"]
        == "meshagent.agent-message.v1"
    )
    assert (
        restored.agents[0].channels.messaging[0].protocol
        == "meshagent.agent-message.v1"
    )
    assert restored.agents[0].channels.messaging[0].prompts is not None
    assert restored.agents[0].channels.messaging[0].prompts[0].name == "welcome"
    assert restored.agents[0].channels.messaging[0].prompts[0].description is None
    assert restored.agents[0].channels.queue is not None
    assert restored.agents[0].channels.queue[0].threading_mode == "default-new"
    assert restored.agents[0].channels.queue[0].message_schema == {
        "type": "object",
        "properties": {"task": {"type": "string"}},
    }
    assert restored.agents[0].channels.toolkit is not None
    assert restored.agents[0].channels.toolkit[0].name == "helper-tools"
    assert restored.agents[0].heartbeat is not None
    assert restored.agents[0].heartbeat.queue == "heartbeats"
    assert (
        restored.agents[0].heartbeat.thread_id
        == "/agents/agent-1/threads/heartbeats/{YYYY}/{MM}/{DD}/{HH}/{mm}/heartbeat.thread"
    )
    assert restored.agents[0].heartbeat.minutes == 60
    assert restored.agents[0].heartbeat.prompt is not None
    assert isinstance(restored.agents[0].heartbeat.prompt[0], AgentFileContent)
    assert (
        restored.agents[0].heartbeat.prompt[0].url
        == "room:///agents/agent-1/heartbeat.md"
    )
    assert isinstance(restored.agents[0].heartbeat.prompt[1], AgentTextContent)
    assert (
        restored.agents[0].heartbeat.prompt[1].text
        == "Review the pending room activity"
    )
    assert isinstance(restored.agents[0].heartbeat.prompt[2], AgentFileContent)
    assert restored.agents[0].heartbeat.prompt[2].url == "room:///docs/today.md"
    assert restored.files is not None
    assert isinstance(restored.files[0], ServiceFileSpec)
    assert restored.files[0].path == "/agents/agent-1/heartbeat.md"
    assert restored.files[0].text == "Review recent room activity before acting."


def test_secret_value_is_id_only() -> None:
    secret = SecretValue.model_validate({"id": "secret-1"})

    assert secret.model_dump(mode="json") == {"id": "secret-1"}
    with pytest.raises(ValidationError):
        SecretValue.model_validate({"id": "secret-1", "name": "secret-name"})
    with pytest.raises(ValidationError):
        EnvironmentVariable.model_validate(
            {
                "name": "TOKEN",
                "secret": {"id": "secret-1", "name": "secret-name"},
            }
        )


def test_secret_value_environment_requires_container_run_as() -> None:
    with pytest.raises(ValidationError, match="container.run_as is required"):
        ServiceSpec.model_validate(
            {
                "version": "v1",
                "kind": "Service",
                "metadata": {"name": "secret-service"},
                "container": {
                    "image": "meshagent/example",
                    "environment": [
                        {"name": "TOKEN", "secret": {"id": "secret-1"}},
                    ],
                },
            }
        )


def test_secret_value_environment_accepts_container_run_as() -> None:
    service = ServiceSpec.model_validate(
        {
            "version": "v1",
            "kind": "Service",
            "metadata": {"name": "secret-service"},
            "container": {
                "image": "meshagent/example",
                "run_as": {"email": "agent@example.com"},
                "environment": [
                    {"name": "TOKEN", "secret": {"id": "secret-1"}},
                ],
            },
        }
    )

    assert service.container is not None
    assert service.container.run_as is not None
    assert service.container.run_as.email == "agent@example.com"
    assert service.container.run_as.scopes == ["*"]
    assert "llm:invoke" in service.container.run_as.effective_scopes()
    assert "secrets:read" in service.container.run_as.effective_scopes()
    assert "project/*" not in service.container.run_as.effective_scopes()


def test_container_run_as_rejects_legacy_string() -> None:
    with pytest.raises(ValidationError):
        ServiceSpec.model_validate(
            {
                "version": "v1",
                "kind": "Service",
                "metadata": {"name": "legacy-service"},
                "container": {
                    "image": "meshagent/example",
                    "run_as": "agent@example.com",
                },
            }
        )


def test_container_run_as_accepts_custom_scopes() -> None:
    service = ServiceSpec.model_validate(
        {
            "version": "v1",
            "kind": "Service",
            "metadata": {"name": "scoped-service"},
            "container": {
                "image": "meshagent/example",
                "run_as": {
                    "email": " Agent@Example.com ",
                    "scopes": ["secrets:proxy", "llm_proxy", "llm_proxy", ""],
                },
            },
        }
    )

    assert service.container is not None
    assert service.container.run_as is not None
    assert service.container.run_as.email == "agent@example.com"
    assert service.container.run_as.scopes == ["secrets:proxy", "llm_proxy"]


def test_service_template_spec_preserves_agent_channels() -> None:
    yaml_spec = """
version: v1
kind: ServiceTemplate
metadata:
  name: channel-template
files:
  - path: /agents/helper/heartbeat.md
    text: Summarize unresolved room work.
agents:
  - name: helper
    email:
      address: "helper-{{role}}@example.com"
    heartbeat:
      queue: heartbeats
      thread_id: /agents/helper/threads/heartbeats/{YYYY}/{MM}/{DD}/{HH}/{mm}/heartbeat.thread
      prompt:
        - type: text
          text: Summarize the request
      minutes: 30
    channels:
      messaging:
        - prompts:
            - name: summary
              prompt: Summarize the request
      queue:
        - queue: jobs
          threading_mode: default-new
      toolkit:
        - name: docs
container:
  image: meshagent/example
"""

    service = ServiceTemplateSpec.from_yaml(
        yaml=yaml_spec,
        values={"role": "ops"},
    ).to_service_spec()

    assert service.agents is not None
    assert service.agents[0].channels is not None
    assert service.agents[0].email is not None
    assert service.agents[0].email.address == "helper-ops@example.com"
    assert service.agents[0].email.public is False
    assert service.agents[0].channels.messaging is not None
    assert (
        service.agents[0].channels.messaging[0].protocol == "meshagent.agent-message.v1"
    )
    assert service.agents[0].channels.messaging[0].prompts is not None
    assert service.agents[0].channels.messaging[0].prompts[0].description is None
    assert (
        service.agents[0].channels.messaging[0].prompts[0].prompt
        == "Summarize the request"
    )
    assert service.agents[0].channels.queue is not None
    assert service.agents[0].channels.queue[0].queue == "jobs"
    assert service.agents[0].channels.queue[0].threading_mode == "default-new"
    assert service.agents[0].channels.toolkit is not None
    assert service.agents[0].channels.toolkit[0].name == "docs"
    assert service.agents[0].heartbeat is not None
    assert service.agents[0].heartbeat.queue == "heartbeats"
    assert service.agents[0].heartbeat.minutes == 30
    assert service.agents[0].heartbeat.prompt is not None
    assert isinstance(service.agents[0].heartbeat.prompt[0], AgentTextContent)
    assert service.agents[0].heartbeat.prompt[0].text == "Summarize the request"
    assert service.files is not None
    assert isinstance(service.files[0], ServiceFileSpec)
    assert service.files[0].path == "/agents/helper/heartbeat.md"
    assert service.files[0].text == "Summarize unresolved room work."


def test_mcp_endpoint_spec_preserves_proxy_secret() -> None:
    service = ServiceSpec.model_validate(
        {
            "version": "v1",
            "kind": "Service",
            "metadata": {"name": "external-mcp"},
            "external": {"url": "https://mcp.example.com"},
            "ports": [
                {
                    "num": 443,
                    "endpoints": [
                        {
                            "path": "/mcp",
                            "mcp": {
                                "label": "Proxy MCP",
                                "use_proxy_secret": "secret-123",
                            },
                        },
                    ],
                },
            ],
        }
    )

    endpoint = service.ports[0].endpoints[0]
    assert endpoint.mcp is not None
    assert endpoint.mcp.use_proxy_secret == "secret-123"
    payload = service.model_dump(mode="json", exclude_none=True)
    assert payload["ports"][0]["endpoints"][0]["mcp"]["use_proxy_secret"] == (
        "secret-123"
    )


def test_port_spec_rejects_reserved_room_infrastructure_port() -> None:
    with pytest.raises(ValidationError, match=str(ROOM_INTERNAL_API_PORT)):
        PortSpec(num=ROOM_INTERNAL_API_PORT, type="http")


@pytest.mark.parametrize(
    "paths",
    [
        [],
        [{"path": "/docs", "targetContent": {"subpath": "site", "index": True}}],
        [{"path": "/docs", "targetContent": {"subpath": "site", "iap": True}}],
    ],
)
def test_agent_routes_allow_websockets_and_public_or_protected_files(paths):
    spec = RouteSpec.model_validate(
        {
            "metadata": {"name": "agent.example.test"},
            "domain": "agent.example.test",
            "backend": {"agent": {"name": "assistant"}},
            "paths": paths,
        }
    )
    assert RouteSpec.model_validate(spec.model_dump(mode="json")) == spec


@pytest.mark.parametrize(
    "path",
    [
        {"targetPort": 80},
        {"targetContent": {}, "stripPrefix": True},
        {"targetContent": {}, "unavailable": "error.html"},
    ],
)
def test_agent_routes_reject_service_options(path):
    with pytest.raises(ValidationError):
        RouteSpec.model_validate(
            {
                "metadata": {"name": "agent.example.test"},
                "domain": "agent.example.test",
                "backend": {"agent": {"name": "assistant"}},
                "paths": [{"path": "/", **path}],
            }
        )
