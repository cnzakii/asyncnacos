import json

import msgspec
import pytest

from asyncnacos.protocol.messages.base import Message, Request, Response, message_type
from asyncnacos.protocol.messages.config import ConfigQueryRequest
from asyncnacos.protocol.messages.connection import ErrorResponse, ServerCheckRequest


class _ProbeResponse(Response, frozen=True):
    text: str | None = None


class _Probe(Request[_ProbeResponse], frozen=True):
    flag: bool = True
    names: list[str] = msgspec.field(default_factory=list)
    text: str | None = None


def _encoded(message: Message) -> dict:
    return json.loads(msgspec.json.encode(message))


def test_request_omits_fields_equal_to_their_default():
    assert _encoded(_Probe()) == {}


def test_request_encodes_changed_fields_with_camel_case_names():
    assert _encoded(_Probe(request_id="9", flag=False, names=["a"], text="")) == {
        "requestId": "9",
        "flag": False,
        "names": ["a"],
        "text": "",
    }


def test_response_encodes_every_field():
    assert _encoded(_ProbeResponse()) == {
        "resultCode": 200,
        "errorCode": 0,
        "message": None,
        "requestId": "",
        "text": None,
    }


@pytest.mark.parametrize(("result_code", "success"), [(200, True), (500, False), (301, False)])
def test_response_success_is_true_only_for_result_code_200(result_code, success):
    assert _ProbeResponse(result_code=result_code).success is success


def test_message_decoding_ignores_unknown_fields():
    body = b'{"requestId":"1","module":"internal","headers":{},"unknown":[1,2]}'

    assert msgspec.json.decode(body, type=ServerCheckRequest) == ServerCheckRequest(request_id="1")


def test_message_type_finds_a_class_by_its_name():
    assert message_type("ConfigQueryRequest") is ConfigQueryRequest
    assert message_type("ErrorResponse") is ErrorResponse


@pytest.mark.parametrize("name", ["Request", "Response", "Message", "_Probe", "_ConfigRequest", "NoSuchMessage"])
def test_message_type_returns_none_for_names_the_server_never_sends(name):
    assert message_type(name) is None


def test_registering_a_second_class_under_a_name_fails():
    with pytest.raises(TypeError, match="ServerCheckRequest"):

        class ServerCheckRequest(Request[Response], frozen=True):
            pass


def test_a_request_without_a_response_type_is_rejected():
    with pytest.raises(TypeError, match="does not name its response type"):

        class UntypedRequest(Request, frozen=True):
            pass
