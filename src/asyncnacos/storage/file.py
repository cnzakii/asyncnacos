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
    """Return key with the empty namespace spelled as the public one, which Nacos treats as the same."""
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

    The root serves one Nacos cluster, since keys do not carry the server address. Both trees are
    created on demand, and the namespace `public` and the empty namespace share one directory.

    Snapshots live under `{root}/snapshot/`, one JSON file per key. They are for the client alone:
    every directory and file name is a short hint followed by a digest, such as
    `snapshot/public/config/DEFAULT_GROUP-3f.../app_yaml-9a....json`. The digest keeps names that
    differ only by case or Unicode normalization apart on case-insensitive file systems, and keeps
    any length or reserved name valid. The file is JSON that holds the key beside the data, which is
    the JSON the client saves, embedded as is, such as `{"key": {...}, "data": {"content": ...}}`. A
    file that is damaged or holds another key is ignored. A snapshot is private to the user (mode 0600).
    A crash may leave a `.*.tmp` file beside a snapshot; it is never read.

    Failover files under `{root}/failover/` are written by an operator, so their names are the key
    as is, except that `/ \\ : * ? " < > | %` and control characters become `%XX`. A config key
    reads the file content as is, a naming key reads a `.json` file; for example:

    ```
    {root}/failover/public/config/DEFAULT_GROUP/application.yaml
    {root}/failover/public/naming/DEFAULT_GROUP/orders.json
    ```

    A key whose name cannot be a file name, which is an empty field, `.`, `..`, a name ending in a
    dot or a space, a Windows device name such as `CON` or `NUL.txt`, or one over 255 bytes, has no
    failover and loads as None. On a case-insensitive file system, a failover file also serves the
    keys that differ from its name only by case, so keep one spelling per key.

    A field of a key that is not valid Unicode text, such as a lone surrogate, raises ValueError.
    """

    def __init__(self, root: str | os.PathLike[str]) -> None:
        """Create a store rooted at `root`, which is created on the first save.

        Args:
            root: The local directory that holds both trees.
        """
        self._snapshots = Path(root) / "snapshot"
        self._failover = Path(root) / "failover"

    async def load_snapshot(self, key: StorageKey) -> bytes | None:
        """Return the snapshot of `key`, or None when it is missing, unreadable, damaged or of another key.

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
            key: What the data belongs to.
            data: A JSON document, which the file holds as is; other data is not saved, with a warning.

        Raises:
            OSError: The file could not be written; the previous snapshot stays.
            ValueError: A field of `key` is not valid Unicode text, such as a lone surrogate.
        """
        path = _snapshot_path(self._snapshots, key)
        raw = msgspec.json.encode(_Envelope(key=_canonical(key), data=msgspec.Raw(data)))
        try:
            await anyio.to_thread.run_sync(_write_snapshot, path, raw)
        except msgspec.DecodeError as error:
            _logger.warning("Could not save the snapshot %s; keeping the previous one: %s", path, error)

    async def load_failover(self, key: StorageKey) -> bytes | None:
        """Return the failover file of `key` as is, or None when it is missing or cannot be read."""
        path = _failover_path(self._failover, key)
        if path is None:
            return None
        return await _load(path)

    def __repr__(self) -> str:
        return f"FileStorage({str(self._snapshots.parent)!r})"
