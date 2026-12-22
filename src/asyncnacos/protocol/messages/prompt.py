"""Messages of the Prompt registry of the AI service."""

import msgspec

from .base import Request, Response

__all__ = ["PromptInfo", "PromptVariableInfo", "QueryPromptRequest", "QueryPromptResponse"]


class PromptVariableInfo(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """One variable of the template of a prompt.

    Attributes:
        name: The name.
        default_value: The value when none is given, or None when one must be.
        description: What the variable stands for.
    """

    name: str
    default_value: str | None = None
    description: str | None = None


class PromptInfo(msgspec.Struct, frozen=True, kw_only=True, rename="camel"):
    """One version of a prompt as a query returns it.

    Attributes:
        prompt_key: The key.
        version: The version.
        template: The text.
        variables: The variables of the template.
    """

    version: str
    prompt_key: str | None = None
    template: str | None = None
    variables: list[PromptVariableInfo] | None = None


class QueryPromptResponse(Response, frozen=True):
    """The answer to a QueryPromptRequest; error code 404 when there is no such prompt or version to read.

    Attributes:
        prompt_info: The prompt.
    """

    prompt_info: PromptInfo | None = None


class QueryPromptRequest(Request[QueryPromptResponse], frozen=True):
    """Reads one version of a prompt: `version` if given, else the one of `label` if given, else the latest.

    Attributes:
        namespace_id: The namespace.
        prompt_key: The key of the prompt.
        version: The version to read.
        label: The label whose version to read.
    """

    namespace_id: str | None = None
    prompt_key: str | None = None
    version: str | None = None
    label: str | None = None
