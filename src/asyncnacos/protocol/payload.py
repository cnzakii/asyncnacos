"""Encoding and decoding of the Payload, Metadata and Any protobuf messages of nacos_grpc_service.proto."""

from collections.abc import Mapping

from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError

from asyncnacos.exceptions import ProtocolError

from ._proto.payload_pb2 import Metadata, Payload

__all__ = ["decode_payload", "encode_payload"]


def encode_payload(type_name: str, body: bytes, headers: Mapping[str, str] | None = None, client_ip: str = "") -> bytes:
    """Serialize a Payload that carries a message body.

    The body goes in `Any.value` and `Any.type_url` stays empty, as the server expects.

    Args:
        type_name: The message type name, put in `Metadata.type`.
        body: The JSON bytes of the message.
        headers: Request headers, put in `Metadata.headers`.
        client_ip: The address the client reports in `Metadata.clientIp`.

    Returns:
        The serialized Payload.
    """
    metadata = Metadata(type=type_name, clientIp=client_ip, headers=headers)
    payload = Payload(metadata=metadata, body=Any(value=body))
    return payload.SerializeToString(deterministic=True)


def decode_payload(data: bytes) -> tuple[str, dict[str, str], bytes]:
    """Parse a serialized Payload.

    Args:
        data: The bytes of a Payload.

    Returns:
        The message type name, the headers and the body bytes. Each is empty when the Payload lacks it.

    Raises:
        ProtocolError: If `data` is not a Payload.
    """
    payload = Payload()
    try:
        payload.ParseFromString(data)
    except DecodeError as error:
        raise ProtocolError(f"Cannot parse the payload: {error}") from error
    return payload.metadata.type, dict(payload.metadata.headers), payload.body.value
