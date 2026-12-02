import json

import pytest

from asyncnacos.exceptions import ProtocolError
from asyncnacos.protocol.codec import decode, encode
from asyncnacos.protocol.messages.config import ConfigPublishRequest, ConfigQueryResponse
from asyncnacos.protocol.payload import decode_payload, encode_payload


def test_encode_types_the_payload_by_class_name_and_puts_headers_in_the_metadata():
    message = ConfigPublishRequest(request_id="1", data_id="d", group="g", content="c")

    type_name, headers, body = decode_payload(encode(message, {"accessToken": "tok"}))

    assert type_name == "ConfigPublishRequest"
    assert headers == {"accessToken": "tok"}
    assert json.loads(body) == {"requestId": "1", "dataId": "d", "group": "g", "content": "c"}


def test_decode_returns_the_message_and_the_headers_of_the_payload():
    message = ConfigPublishRequest(request_id="1", data_id="d", group="g", tenant="", content="c", cas_md5="m")

    assert decode(encode(message, {"accessToken": "tok"})) == (message, {"accessToken": "tok"})


def test_decode_returns_a_response_with_its_defaults_filled_in():
    data = encode_payload("ConfigQueryResponse", b'{"content":"x"}')

    assert decode(data) == (ConfigQueryResponse(content="x"), {})


def test_decode_rejects_an_unknown_message_type():
    with pytest.raises(ProtocolError, match="Unknown message type 'NoSuchRequest'"):
        decode(encode_payload("NoSuchRequest", b"{}"))


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b"{not json", id="malformed"),
        pytest.param(b"[]", id="not-an-object"),
        pytest.param(b'{"requestId":5}', id="wrong-field-type"),
    ],
)
def test_decode_rejects_a_body_that_is_not_json_for_the_message(body):
    with pytest.raises(ProtocolError, match="Cannot decode the body of ConfigPublishRequest"):
        decode(encode_payload("ConfigPublishRequest", body))


def test_decode_rejects_bytes_that_are_not_a_payload():
    with pytest.raises(ProtocolError, match="Cannot parse the payload"):
        decode(b"\xff\xff\xff")
