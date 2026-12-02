"""SingleEntry, which allows one block of a client at a time."""

import threading

__all__ = ["SingleEntry"]


class SingleEntry:
    """The guard of a client's `with` or `async with` block, entered first on entering and left last on leaving.

    While a block holds it, entering the client again, nested, from another task or from another thread, raises
    instead of replacing the state of the open block; once the block has left, the client may be entered again.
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
