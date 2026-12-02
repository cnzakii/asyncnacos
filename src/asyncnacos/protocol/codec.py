"""Conversion between a Payload and the message it carries, keyed by the message type name."""

from collections.abc import Mapping

import msgspec

from asyncnacos.exceptions import ProtocolError

from .messages.base import Message, message_type
from .payload import decode_payload, encode_payload

__all__ = ["decode", "encode"]


def encode(message: Message, headers: Mapping[str, str] | None = None, client_ip: str = "") -> bytes:
    """Serialize a message as a Payload.

    Args:
        message: The message to send.
        headers: Request headers, which travel in the Payload metadata and not in the JSON.
        client_ip: The address of the client, which travels in the Payload metadata.

    Returns:
        The serialized Payload, typed by the class name of `message`.
    """
    return encode_payload(type(message).__name__, msgspec.json.encode(message), headers, client_ip)


def decode(data: bytes) -> tuple[Message, dict[str, str]]:
    """Parse a serialized Payload into the message it carries.

    Args:
        data: The bytes of a Payload.

    Returns:
        The message and the headers of the Payload.

    Raises:
        ProtocolError: If `data` is not a Payload, the message type is unknown, or the body does not have the
            structure of that type.
    """
    type_name, headers, body = decode_payload(data)
    message_class = message_type(type_name)
    if message_class is None:
        raise ProtocolError(f"Unknown message type {type_name!r}")
    try:
        message = msgspec.json.decode(body, type=message_class)
    except msgspec.DecodeError as error:
        raise ProtocolError(f"Cannot decode the body of {type_name}: {error}") from error
    return message, headers
