from pathlib import Path

import pytest

from asyncnacos.exceptions import ProtocolError
from asyncnacos.protocol.payload import decode_payload, encode_payload

_GOLDEN = Path(__file__).parents[2] / "data" / "payload_service_query.bin"
_BODY = b'{"requestId":"7","namespace":"public","serviceName":"orders","groupName":"DEFAULT_GROUP"}'


def test_encode_payload_matches_the_bytes_of_the_official_proto():
    data = encode_payload("ServiceQueryRequest", _BODY, {"accessToken": "tok"}, "10.0.0.1")

    assert data == _GOLDEN.read_bytes()


def test_decode_payload_reads_the_bytes_of_the_official_proto():
    assert decode_payload(_GOLDEN.read_bytes()) == ("ServiceQueryRequest", {"accessToken": "tok"}, _BODY)


def test_payload_round_trips_type_headers_and_body():
    headers = {"accessToken": "tok", "app": "orders"}

    data = encode_payload("InstanceRequest", b'{"a":1}', headers)

    assert decode_payload(data) == ("InstanceRequest", headers, b'{"a":1}')


def test_decode_payload_returns_empty_values_for_missing_parts():
    assert decode_payload(b"") == ("", {}, b"")


@pytest.mark.parametrize(
    "data",
    [pytest.param(b"\xff\xff\xff", id="invalid-tag"), pytest.param(_GOLDEN.read_bytes()[:-3], id="truncated")],
)
def test_decode_payload_rejects_bytes_that_are_not_a_payload(data):
    with pytest.raises(ProtocolError, match="Cannot parse the payload"):
        decode_payload(data)
