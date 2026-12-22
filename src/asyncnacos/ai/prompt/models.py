"""The models of the Prompt registry: a prompt, its variables, and which version of it a read asks for."""

from typing import Annotated

import msgspec

__all__ = ["NonBlank", "Prompt", "PromptQuery", "PromptVariable"]

NonBlank = Annotated[str, msgspec.Meta(pattern=r"\S")]
"""A string that is not blank: the server refuses a blank key, and takes a blank version or label for none."""


class PromptQuery(msgspec.Struct, frozen=True, kw_only=True):
    """Which version of which prompt a read asks for, within the namespace of a client.

    Attributes:
        key: The key of the prompt.
        version: The version, or None.
        label: The label whose version to read, or None; without both, the latest is read.
    """

    key: NonBlank
    version: NonBlank | None = None
    label: NonBlank | None = None


class PromptVariable(msgspec.Struct, frozen=True, kw_only=True):
    """One variable of the template of a prompt.

    Attributes:
        name: The name, which the template holds as `{{name}}`.
        default: The value when none is given, or None when the variable is required.
        description: What the variable stands for.
    """

    name: str
    default: str | None
    description: str


class Prompt(msgspec.Struct, frozen=True, kw_only=True):
    """One version of a prompt.

    Attributes:
        key: The key.
        version: The version.
        template: The text, with its variables as Nacos keeps them: the client does not fill them in.
        variables: The variables of the template.
    """

    key: str
    version: str
    template: str
    variables: tuple[PromptVariable, ...]
