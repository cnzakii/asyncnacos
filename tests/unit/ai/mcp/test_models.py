import pytest

from asyncnacos.ai import McpEndpoint


@pytest.mark.parametrize(
    ("endpoint", "url"),
    [
        pytest.param(
            McpEndpoint(scheme="http", host="10.0.0.1", port=8000, path="/mcp"), "http://10.0.0.1:8000/mcp", id="ipv4"
        ),
        pytest.param(
            McpEndpoint(scheme="https", host="fd00::1", port=443, path="/sse"), "https://[fd00::1]:443/sse", id="ipv6"
        ),
        pytest.param(
            McpEndpoint(scheme="https", host="mcp.example.com", port=8443), "https://mcp.example.com:8443", id="no-path"
        ),
        pytest.param(
            McpEndpoint(scheme="http", host="10.0.0.1", port=80, path="mcp"), "http://10.0.0.1:80/mcp", id="bare-path"
        ),
    ],
)
def test_url_is_ready_to_connect_to(endpoint: McpEndpoint, url: str) -> None:
    assert endpoint.url == url
