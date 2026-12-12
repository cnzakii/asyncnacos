"""Message, Request, Response and the registry from message type names to classes."""

from typing import Any, ClassVar, Generic, TypeVar, get_args

import msgspec

__all__ = ["Message", "Request", "Response", "message_type"]

R = TypeVar("R", bound="Response")

_registry: dict[str, type["Message"]] = {}
_responses: dict[type["Request[Any]"], Any] = {}


class Message(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """A message whose JSON encoding is the body of a Payload.

    A subclass registers under its class name, which is the message type the server matches on. A class whose
    name starts with an underscore is an abstract base and does not register. Decoding ignores unknown fields.
    """

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if cls.__module__ == __name__ or cls.__name__.startswith("_"):
            return
        if cls.__name__ in _registry:
            raise TypeError(f"The message type {cls.__name__!r} is already registered")
        _registry[cls.__name__] = cls


class Response(Message, frozen=True):
    """The answer to a Request.

    Every field is encoded, because the server reads `resultCode` even when it is the default.

    Attributes:
        result_code: 200 for success.
        error_code: The Nacos error code of a failure, or 0.
        message: A description of a failure.
        request_id: The `request_id` of the Request this answers.
        busy_codes: The error codes with which a response of this type says that the server did nothing and asks
            to be asked again later; a class attribute, never encoded.
    """

    busy_codes: ClassVar[frozenset[int]] = frozenset()

    result_code: int = 200
    error_code: int = 0
    message: str | None = None
    request_id: str = ""

    @property
    def success(self) -> bool:
        """Whether `result_code` is 200."""
        return self.result_code == 200


class Request(Message, Generic[R], frozen=True, omit_defaults=True):
    """A message that expects a Response of type R: a request of the client or a push of the server.

    A concrete subclass names its response type as the type argument, such as
    `class ConfigQueryRequest(Request[ConfigQueryResponse])`. Fields equal to their default are not encoded, so
    each default must equal the initial value of the field in the Java class, which the server then assumes.
    Headers travel in the Payload, never in the JSON.

    Attributes:
        request_id: Matches a Response to its Request.
    """

    request_id: str = ""

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if cls.__name__.startswith("_"):
            return
        arguments = [argument for base in cls.__dict__.get("__orig_bases__", ()) for argument in get_args(base)]
        responses = [
            argument for argument in arguments if isinstance(argument, type) and issubclass(argument, Response)
        ]
        if not responses:
            raise TypeError(f"The request type {cls.__name__!r} does not name its response type")
        _responses[cls] = responses[0]

    @property
    def response_type(self) -> type[R]:
        """The class of the Response that answers this request."""
        return _responses[type(self)]


def message_type(name: str) -> type[Message] | None:
    """Look up a message class by the type name of its Payload.

    Args:
        name: The Java simple class name, as in `Metadata.type`.

    Returns:
        The registered class, or None if no message has that name.
    """
    return _registry.get(name)
