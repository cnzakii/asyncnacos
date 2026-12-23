"""SingleEntry, which allows one block of a client at a time."""

import threading

__all__ = ["SingleEntry"]


class SingleEntry:
    """Allows only one open `with` or `async with` block of a client at a time.

    The client enters it first and leaves it last. While a block is open, entering the client again raises, whether
    nested, from another task or from another thread. This protects the state of the open block. Once the block has
    left, the client may be entered again.
    """

    def __init__(self, name: str) -> None:
        """Guard the client called `name` in the error."""
        self._name = name
        self._lock = threading.Lock()

    def __enter__(self) -> None:
        """Hold the guard.

        Raises:
            RuntimeError: A block of the client is open.
        """
        if not self._lock.acquire(blocking=False):
            raise RuntimeError(f"{self._name} is already open; enter it again only after its block has left")

    def __exit__(self, *exc_info: object) -> None:
        self._lock.release()
