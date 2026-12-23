"""FileStorage: snapshots and failover data in one local directory."""

import contextlib
import hashlib
import logging
import os
import re
import tempfile
from pathlib import Path

import anyio.to_thread
import msgspec

from asyncnacos.protocol import PUBLIC_NAMESPACE

from .base import StorageKey

__all__ = ["FileStorage"]

_logger = logging.getLogger(__name__)

_MAX_NAME_BYTES = 255

_NOT_ALNUM = re.compile(r"[^A-Za-z0-9]+")
# Characters that no common file system accepts in a name, plus `%`, which starts an escape.
_UNPORTABLE = re.compile(r'[\x00-\x1f\x7f/\\:*?"<>|%]')
_WINDOWS_DEVICE = re.compile(r"(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])(\..*)?", re.IGNORECASE)


class _Envelope(msgspec.Struct, frozen=True, kw_only=True):
    """What a snapshot file holds: the key it belongs to and the data, a JSON document embedded as is."""

    key: StorageKey
    data: msgspec.Raw


def _canonical(key: StorageKey) -> StorageKey:
    """Return `key` with an empty namespace replaced by `public`. Nacos treats the two as the same."""
    return msgspec.structs.replace(key, namespace=key.namespace or PUBLIC_NAMESPACE)


def _snapshot_segment(value: str) -> str:
    """Map any string to a directory or file name that no other string shares, on any file system.

    The name is a readable ASCII hint followed by a digest of the exact string. The digest is lowercase
    hexadecimal, so strings that differ only by case or Unicode normalization stay distinct on file
    systems that fold them. The name is short, never reserved, and holds no separator.
    """
    digest = hashlib.sha256(value.encode()).hexdigest()[:32]
    hint = _NOT_ALNUM.sub("_", value)[:32] or "_"
    return f"{hint}-{digest}"


def _snapshot_path(root: Path, key: StorageKey) -> Path:
    key = _canonical(key)
    parts = (key.namespace, key.module, key.group, key.name)
    *directories, name = (_snapshot_segment(part) for part in parts)
    return root.joinpath(*directories, f"{name}.json")


def _failover_segment(value: str, suffix: str = "") -> str | None:
    """Escape value into a file name an operator can type, or return None when no such name exists."""
    segment = _UNPORTABLE.sub(lambda match: f"%{ord(match[0]):02X}", value) + suffix
    if (
        not value
        or segment in {".", ".."}
        or segment.endswith((".", " "))
        or _WINDOWS_DEVICE.fullmatch(segment)
        or len(segment.encode()) > _MAX_NAME_BYTES
    ):
        return None
    return segment


def _failover_path(root: Path, key: StorageKey) -> Path | None:
    key = _canonical(key)
    suffix = ".json" if key.module == "naming" else ""
    namespace = _failover_segment(key.namespace)
    group = _failover_segment(key.group)
    name = _failover_segment(key.name, suffix)
    if namespace is None or group is None or name is None:
        return None
    return root / namespace / key.module / group / name


def _read(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except (FileNotFoundError, NotADirectoryError):
        return None


def _write_snapshot(path: Path, raw: bytes) -> None:
    # The data is embedded as is, so data that is not JSON would leave a file that no load can read.
    msgspec.json.decode(raw, type=_Envelope)
    _write(path, raw)


def _write(path: Path, data: bytes) -> None:
    """Replace path with data through a temporary file in its directory, so a reader never sees a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # A unique name per call keeps concurrent writers of one key from sharing a temporary file.
    descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".", suffix=".tmp")
    try:
        with os.fdopen(descriptor, "wb") as file:
            file.write(data)
            file.flush()
            # The data reaches the disk before the rename, so a crash leaves the old file or the new one.
            os.fsync(file.fileno())
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


async def _load(path: Path) -> bytes | None:
    """Read path in a worker thread; a missing file is None, an unreadable one is logged and None."""
    try:
        return await anyio.to_thread.run_sync(_read, path)
    except OSError as error:
        _logger.warning("Could not read the local file %s; ignoring it: %s", path, error)
        return None


class FileStorage:
    """A Storage that keeps snapshots and failover data as files under one root directory.

    Use a separate root for each Nacos cluster, because the paths do not include the server address. The empty
    namespace is stored as `public`.

    Snapshots are in `{root}/snapshot/`, one JSON file per key. Only the client uses them. Each path is made of
    short hints and digests, such as `snapshot/public-ef.../config-b7.../DEFAULT_GROUP-12.../app_yaml-0b....json`. A
    snapshot is private to the user (mode 0600). A file that is damaged or holds another key is ignored. A crash may
    leave a `.*.tmp` file beside a snapshot; it is never read.

    Failover files are in `{root}/failover/`. An operator writes them, and the client only reads them. For a
    configuration, the file holds the content as is. For a service, it is a `.json` file. For example:

    ```
    {root}/failover/public/config/DEFAULT_GROUP/application.yaml
    {root}/failover/public/naming/DEFAULT_GROUP/orders.json
    ```

    In the directory and file names, write `/ \\ : * ? " < > | %` and control characters as `%XX`.

    Some names cannot be file names, so their keys have no failover data: an empty group or name, `.`, `..`, a name
    that ends in a dot or a space, a Windows device name such as `CON` or `NUL.txt`, and a name over 255 bytes.

    On a case-insensitive file system, a failover file also applies to keys that differ from it only by case. Use
    one spelling per key.
    """

    def __init__(self, root: str | os.PathLike[str]) -> None:
        """Set the root directory.

        Args:
            root: The local directory for snapshots and failover data. The first save creates it.
        """
        self._snapshots = Path(root) / "snapshot"
        self._failover = Path(root) / "failover"

    async def load_snapshot(self, key: StorageKey) -> bytes | None:
        """Return the snapshot of `key`, or None if it is missing, unreadable, damaged or of another key.

        Raises:
            ValueError: A field of `key` is not valid Unicode text, such as a lone surrogate.
        """
        path = _snapshot_path(self._snapshots, key)
        raw = await _load(path)
        if raw is None:
            return None
        try:
            envelope = msgspec.json.decode(raw, type=_Envelope)
        except msgspec.DecodeError as error:
            _logger.warning("The snapshot %s is damaged; ignoring it: %s", path, error)
            return None
        if envelope.key != _canonical(key):
            _logger.warning("The snapshot %s belongs to another key; ignoring it", path)
            return None
        return bytes(envelope.data)

    async def save_snapshot(self, key: StorageKey, data: bytes) -> None:
        """Replace the snapshot of `key` atomically.

        Args:
            key: The key of the data.
            data: A JSON document. Anything else is not saved, and a warning is logged.

        Raises:
            OSError: The file could not be written. The previous snapshot is still in place.
            ValueError: A field of `key` is not valid Unicode text, such as a lone surrogate.
        """
        path = _snapshot_path(self._snapshots, key)
        raw = msgspec.json.encode(_Envelope(key=_canonical(key), data=msgspec.Raw(data)))
        try:
            await anyio.to_thread.run_sync(_write_snapshot, path, raw)
        except msgspec.DecodeError as error:
            _logger.warning("Could not save the snapshot %s; keeping the previous one: %s", path, error)

    async def load_failover(self, key: StorageKey) -> bytes | None:
        """Return the content of the failover file of `key`, or None if it is missing or cannot be read.

        Raises:
            ValueError: A field of `key` is not valid Unicode text, such as a lone surrogate.
        """
        path = _failover_path(self._failover, key)
        if path is None:
            return None
        return await _load(path)

    def __repr__(self) -> str:
        return f"FileStorage({str(self._snapshots.parent)!r})"
