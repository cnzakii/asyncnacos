import json

import msgspec
import pytest

from asyncnacos.protocol.codec import decode
from asyncnacos.protocol.messages.base import Message, message_type
from asyncnacos.protocol.messages.mcp import (
    McpEndpointInfo,
    McpServerBasicInfo,
    McpServerDetailInfo,
    McpServerEndpointRequest,
    McpServerEndpointResponse,
    McpServerRemoteServiceConfig,
    McpToolMeta,
    McpToolSpecification,
    QueryMcpServerRequest,
    QueryMcpServerResponse,
    ReleaseMcpServerRequest,
    ReleaseMcpServerResponse,
    ServerVersionDetail,
)
from asyncnacos.protocol.payload import encode_payload

_TOOL = {"name": "add", "description": "adds", "inputSchema": {"type": "object"}}

_ENCODED = [
    pytest.param(
        QueryMcpServerRequest(request_id="1", namespace_id="public", mcp_name="calc", version="1.0.0"),
        {"requestId": "1", "namespaceId": "public", "mcpName": "calc", "version": "1.0.0"},
        id="QueryMcpServerRequest",
    ),
    pytest.param(
        QueryMcpServerRequest(namespace_id="public", mcp_name="calc"),
        {"namespaceId": "public", "mcpName": "calc"},
        id="QueryMcpServerRequest-latest",
    ),
    pytest.param(
        ReleaseMcpServerRequest(
            namespace_id="public",
            mcp_name="calc",
            server_specification=McpServerBasicInfo(
                name="calc",
                protocol="mcp-streamable",
                front_protocol="mcp-streamable",
                description="",
                version_detail=ServerVersionDetail(version="1.0.0", is_latest=False),
                remote_server_config=McpServerRemoteServiceConfig(export_path="/mcp"),
            ),
            tool_specification=McpToolSpecification(tools=[_TOOL]),
        ),
        {
            "namespaceId": "public",
            "mcpName": "calc",
            "serverSpecification": {
                "name": "calc",
                "protocol": "mcp-streamable",
                "frontProtocol": "mcp-streamable",
                "description": "",
                # The version detail alone is spelled in snake case.
                "versionDetail": {"version": "1.0.0", "is_latest": False},
                "remoteServerConfig": {"exportPath": "/mcp"},
            },
            "toolSpecification": {"tools": [_TOOL]},
        },
        id="ReleaseMcpServerRequest",
    ),
    pytest.param(
        McpServerEndpointRequest(
            namespace_id="public",
            mcp_name="calc",
            address="10.0.0.1",
            port=8000,
            version="1.0.0",
            type="registerEndpoint",
        ),
        {
            "namespaceId": "public",
            "mcpName": "calc",
            "address": "10.0.0.1",
            "port": 8000,
            "version": "1.0.0",
            "type": "registerEndpoint",
        },
        id="McpServerEndpointRequest",
    ),
]


@pytest.mark.parametrize(("message", "expected"), _ENCODED)
def test_message_encodes_to_the_json_the_server_reads(message: Message, expected):
    assert json.loads(msgspec.json.encode(message)) == expected
    assert message_type(type(message).__name__) is type(message)


@pytest.mark.parametrize(
    ("type_name", "body", "expected"),
    [
        pytest.param(
            "QueryMcpServerResponse",
            # What a 3.3.1 server answered, which leaves out the fields that are null.
            {
                "resultCode": 200,
                "errorCode": 0,
                "mcpServerDetailInfo": {
                    "namespaceId": "public",
                    "id": "903f8ccb-f3ee-4533-bc0d-1f973b7ccb1b",
                    "name": "calc",
                    "protocol": "mcp-streamable",
                    "frontProtocol": "mcp-streamable",
                    "description": "d",
                    "versionDetail": {"version": "1.0.0", "release_date": "2026-12-22T04:57:13Z", "is_latest": False},
                    "version": "1.0.0",
                    "remoteServerConfig": {
                        "serviceRef": {
                            "namespaceId": "public",
                            "groupName": "mcp-endpoints",
                            "serviceName": "calc::1.0.0",
                        },
                        "exportPath": "/mcp",
                    },
                    "enabled": True,
                    "status": "active",
                    "capabilities": ["TOOL"],
                    "backendEndpoints": [{"address": "10.9.0.1", "port": 8000, "path": "/mcp"}],
                    "frontendEndpoints": [],
                    "toolSpec": {"tools": [_TOOL], "toolsMeta": {}, "securitySchemes": [], "extensions": {}},
                    "allVersions": [
                        {"version": "1.0.0", "release_date": "2026-12-22T04:57:13Z", "is_latest": False},
                        {"version": "2.0.0", "is_latest": False},
                        {"version": "3.0.0", "release_date": "2026-12-22T04:57:15Z", "is_latest": True},
                    ],
                },
                "success": True,
            },
            QueryMcpServerResponse(
                mcp_server_detail_info=McpServerDetailInfo(
                    name="calc",
                    protocol="mcp-streamable",
                    front_protocol="mcp-streamable",
                    description="d",
                    version_detail=ServerVersionDetail(
                        version="1.0.0", release_date="2026-12-22T04:57:13Z", is_latest=False
                    ),
                    remote_server_config=McpServerRemoteServiceConfig(export_path="/mcp"),
                    backend_endpoints=[McpEndpointInfo(address="10.9.0.1", port=8000, path="/mcp")],
                    frontend_endpoints=[],
                    tool_spec=McpToolSpecification(tools=[_TOOL], tools_meta={}),
                )
            ),
            id="QueryMcpServerResponse",
        ),
        pytest.param(
            "QueryMcpServerResponse",
            {"resultCode": 500, "errorCode": 404, "message": "MCP server `calc` not found", "success": False},
            QueryMcpServerResponse(result_code=500, error_code=404, message="MCP server `calc` not found"),
            id="QueryMcpServerResponse-not-found",
        ),
        pytest.param(
            "QueryMcpServerResponse",
            {
                "resultCode": 200,
                "mcpServerDetailInfo": {
                    "enabled": False,
                    "frontendEndpoints": [
                        {"protocol": "https", "address": "gw", "port": 443, "headers": [{"name": "k"}]}
                    ],
                    "toolSpec": {"toolsMeta": {"add": {"invokeContext": {}, "enabled": False}}},
                },
            },
            QueryMcpServerResponse(
                mcp_server_detail_info=McpServerDetailInfo(
                    enabled=False,
                    frontend_endpoints=[
                        McpEndpointInfo(protocol="https", address="gw", port=443, headers=[{"name": "k"}])
                    ],
                    tool_spec=McpToolSpecification(tools_meta={"add": McpToolMeta(enabled=False)}),
                )
            ),
            id="QueryMcpServerResponse-disabled-with-frontend-and-disabled-tool",
        ),
        pytest.param(
            "ReleaseMcpServerResponse",
            {"resultCode": 200, "errorCode": 0, "success": True, "mcpId": "61877868"},
            ReleaseMcpServerResponse(mcp_id="61877868"),
            id="ReleaseMcpServerResponse",
        ),
        pytest.param(
            "McpServerEndpointResponse",
            {"resultCode": 200, "errorCode": 0, "success": True, "type": "deregisterEndpoint"},
            McpServerEndpointResponse(type="deregisterEndpoint"),
            id="McpServerEndpointResponse",
        ),
    ],
)
def test_message_decodes_the_json_the_java_server_writes(type_name, body, expected):
    data = encode_payload(type_name, json.dumps(body).encode())

    assert decode(data) == (expected, {})
