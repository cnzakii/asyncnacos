import pytest

from asyncnacos.transport.address import Address


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("10.0.0.1", Address("10.0.0.1", 8848)),
        ("10.0.0.1:18848", Address("10.0.0.1", 18848)),
        (" nacos.example.com:80 ", Address("nacos.example.com", 80)),
        ("[::1]:8848", Address("::1", 8848)),
        ("[fe80::1]", Address("fe80::1", 8848)),
        ("fe80::1", Address("fe80::1", 8848)),
    ],
    ids=["ipv4", "ipv4-port", "hostname-spaces", "ipv6-port", "ipv6-brackets", "ipv6-bare"],
)
def test_parse_accepts_host_with_optional_port(text: str, expected: Address) -> None:
    assert Address.parse(text) == expected


@pytest.mark.parametrize(
    "text", ["", ":8848", "host:0", "host:65536", "host:http", "[::1", "[abc]:1", "user@host:1", "host/x"], ids=repr
)
def test_parse_rejects_malformed_address(text: str) -> None:
    with pytest.raises(ValueError, match="Not a server address"):
        Address.parse(text)


def test_str_round_trips_through_parse() -> None:
    for address in (Address("10.0.0.1", 9000), Address("::1", 8848)):
        assert Address.parse(str(address)) == address
