"""Properties of the codec for every message type: what encode gives, decode returns, and nothing else escapes."""

import contextlib
import enum
import types
import typing
from typing import Any

import msgspec
import pytest
from hypothesis import given
from hypothesis import strategies as st

from asyncnacos.exceptions import ProtocolError
from asyncnacos.protocol import Message, decode, encode, message_type
from asyncnacos.protocol._proto.payload_pb2 import Payload
from asyncnacos.protocol.messages import config, connection, lock, naming
from asyncnacos.protocol.payload import decode_payload, encode_payload

_INTS = st.integers(-(2**63), 2**63 - 1)
_FLOATS = st.floats(allow_nan=False, allow_infinity=False)
_JSON = st.recursive(
    st.none() | st.booleans() | _INTS | _FLOATS | st.text(),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3),
    max_leaves=6,
)
_TEXTS = st.dictionaries(st.text(), st.text(), max_size=4)

_MESSAGES = sorted(
    (
        item
        for module in (config, connection, lock, naming)
        for item in map(vars(module).get, module.__all__)
        if isinstance(item, type) and issubclass(item, Message)
    ),
    key=lambda item: item.__name__,
)


def _strategy(tp: Any) -> st.SearchStrategy[Any]:
    """A strategy for the values of a field of a message, which only holds what JSON carries."""
    origin = typing.get_origin(tp)
    if tp is Any:
        return _JSON
    if tp is int:
        return _INTS
    if tp is float:
        return _FLOATS
    if tp is type(None) or tp in (str, bool):
        return st.from_type(tp)
    if origin in (typing.Union, types.UnionType):
        return st.one_of(*(_strategy(argument) for argument in typing.get_args(tp)))
    if origin is list:
        return st.lists(_strategy(typing.get_args(tp)[0]), max_size=3)
    if origin is dict:
        key, value = typing.get_args(tp)
        return st.dictionaries(_strategy(key), _strategy(value), max_size=3)
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        return st.sampled_from(list(tp))
    if isinstance(tp, type) and issubclass(tp, msgspec.Struct):
        return st.builds(tp, **{field.name: _strategy(field.type) for field in msgspec.structs.fields(tp)})
    raise NotImplementedError(tp)


def test_every_message_class_is_found_by_its_name() -> None:
    assert len(_MESSAGES) > 40
    assert all(message_type(item.__name__) is item for item in _MESSAGES)


@pytest.mark.parametrize("message_class", _MESSAGES, ids=lambda item: item.__name__)
@given(data=st.data())
def test_a_message_decodes_to_itself_with_its_headers_and_client_ip(message_class: type[Message], data) -> None:
    message = data.draw(_strategy(message_class))
    headers = data.draw(_TEXTS)
    client_ip = data.draw(st.text(max_size=20))

    encoded = encode(message, headers, client_ip)
    decoded, decoded_headers = decode(encoded)

    assert decoded == message
    assert type(decoded) is message_class
    assert decoded_headers == headers
    # `decode` returns no client IP, so read it where the server does.
    payload = Payload.FromString(encoded)
    assert (payload.metadata.type, payload.metadata.clientIp) == (message_class.__name__, client_ip)


@given(type_name=st.text(), body=st.binary(), headers=_TEXTS, client_ip=st.text())
def test_a_payload_gives_back_its_type_headers_and_body(
    type_name: str, body: bytes, headers: dict[str, str], client_ip: str
) -> None:
    assert decode_payload(encode_payload(type_name, body, headers, client_ip)) == (type_name, headers, body)


@given(st.binary())
def test_decoding_arbitrary_bytes_raises_nothing_but_protocol_error(data: bytes) -> None:
    with contextlib.suppress(ProtocolError):
        decode(data)


@given(
    type_name=st.sampled_from([item.__name__ for item in _MESSAGES]),
    body=st.binary() | _JSON.map(msgspec.json.encode),
)
def test_decoding_any_body_of_a_known_type_raises_nothing_but_protocol_error(type_name: str, body: bytes) -> None:
    with contextlib.suppress(ProtocolError):
        decode(encode_payload(type_name, body))


@given(data=st.data())
def test_a_damaged_message_decodes_or_raises_protocol_error(data) -> None:
    message_class = data.draw(st.sampled_from(_MESSAGES))
    encoded = bytearray(encode(data.draw(_strategy(message_class)), data.draw(_TEXTS)))
    for _ in range(data.draw(st.integers(1, 3))):
        encoded[data.draw(st.integers(0, len(encoded) - 1))] = data.draw(st.integers(0, 255))
    damaged = bytes(encoded[: data.draw(st.integers(0, len(encoded)))])

    with contextlib.suppress(ProtocolError):
        decode(damaged)
