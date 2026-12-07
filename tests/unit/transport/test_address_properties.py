"""Properties of the parsing of the address of a server."""

import ipaddress

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from asyncnacos.transport.address import Address

_LABELS = st.from_regex(r"\A[a-z0-9]([a-z0-9-]{0,10}[a-z0-9])?\Z")
_HOSTS = (
    st.lists(_LABELS, min_size=1, max_size=3).map(".".join)
    | st.ip_addresses(v=4).map(str)
    | st.ip_addresses(v=6).map(str)
)
_PORTS = st.integers(1, 65535)


@given(host=_HOSTS, port=_PORTS)
def test_an_address_parses_back_from_its_text(host: str, port: int) -> None:
    address = Address(host, port)

    assert Address.parse(str(address)) == address


@given(host=_HOSTS, port=_PORTS)
def test_a_host_with_a_port_parses_with_that_port_and_without_one_with_the_default(host: str, port: int) -> None:
    bracketed = f"[{host}]" if ":" in host else host

    assert Address.parse(f"{bracketed}:{port}") == Address(host, port)
    assert Address.parse(bracketed, default_port=port) == Address(host, port)


@given(ip=st.ip_addresses(), port=_PORTS)
def test_a_bare_ip_address_takes_the_default_port_however_many_colons_it_has(
    ip: ipaddress.IPv4Address | ipaddress.IPv6Address, port: int
) -> None:
    assert Address.parse(str(ip), default_port=port) == Address(str(ip), port)


@given(text=st.text(), default_port=_PORTS)
def test_parsing_any_text_gives_a_valid_address_or_raises_value_error(text: str, default_port: int) -> None:
    try:
        address = Address.parse(text, default_port=default_port)
    except ValueError:
        return

    assert address.host != ""
    assert 1 <= address.port <= 65535
    assert Address.parse(str(address)) == address


@given(text=st.text(), port=st.integers(-5, 70000))
def test_a_port_out_of_range_is_refused(text: str, port: int) -> None:
    if 1 <= port <= 65535:
        return

    with pytest.raises(ValueError, match="Not a server address"):
        Address.parse(f"{text.replace(':', '')}:{port}")


@pytest.mark.xfail(
    strict=True,
    reason="Address.parse takes any text before the port as the host: `a b` and `a\\x00` are accepted, and urlsplit "
    "drops a tab or a newline from `a\\tb`, so the host is not the one that was given",
)
@given(text=st.text())
@example(text="a b")
def test_an_accepted_host_holds_no_whitespace_or_control_character(text: str) -> None:
    try:
        host = Address.parse(text).host
    except ValueError:
        return

    assert not any(char.isspace() or not char.isprintable() for char in host)
