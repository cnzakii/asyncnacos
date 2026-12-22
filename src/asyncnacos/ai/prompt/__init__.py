"""The Prompt registry: PromptClient and what it reads of a prompt."""

from .client import PromptClient
from .models import Prompt, PromptVariable

__all__ = ["Prompt", "PromptClient", "PromptVariable"]
