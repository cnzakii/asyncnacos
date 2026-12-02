import json
import logging
import os
import sys
import unicodedata
from pathlib import Path
from typing import Literal

import anyio
import msgspec
import pytest

from asyncnacos.storage import FileStorage, StorageKey

_posix_only = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX directory permissions, which Windows and root ignore",
)


def _key(
    module: Literal["config", "naming"] = "config",
    namespace: str = "ns",
    group: str = "DEFAULT_GROUP",
    name: str = "app.yaml",
) -> StorageKey:
    return StorageKey(module=module, namespace=namespace, group=group, name=name)


def _files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_file())


def _only_file(root: Path) -> Path:
    (path,) = _files(root)
    return path


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param(_key(name="App.yaml"), _key(name="app.yaml"), id="name-case"),
        pytest.param(_key(group="Group"), _key(group="group"), id="group-case"),
        pytest.param(_key(namespace="NS"), _key(namespace="ns"), id="namespace-case"),
        pytest.param(_key(name="café"), _key(name="café"), id="unicode-normalization"),
        pytest.param(_key(name="a/b"), _key(name="a_b"), id="separator-versus-underscore"),
        pytest.param(_key(name="x%2Fy"), _key(name="x/y"), id="escape-lookalike"),
    ],
)
async def test_snapshot_keys_that_a_folding_file_system_would_merge_stay_separate(
    tmp_path: Path, first: StorageKey, second: StorageKey
) -> None:
    store = FileStorage(tmp_path)

    await store.save_snapshot(first, b'"first"')
    await store.save_snapshot(second, b'"second"')

    first_path, second_path = _files(tmp_path)
    assert first_path != second_path
    folded = {
        unicodedata.normalize("NFKD", str(path.relative_to(tmp_path))).casefold() for path in (first_path, second_path)
    }
    assert len(folded) == 2
    assert await store.load_snapshot(first) == b'"first"'
    assert await store.load_snapshot(second) == b'"second"'


@pytest.mark.anyio
@pytest.mark.parametrize(
    "name",
    [
        pytest.param("n" * 300, id="over-255-bytes"),
        pytest.param("数" * 100, id="over-255-bytes-in-utf8"),
        pytest.param("CON", id="windows-device"),
        pytest.param("nul.txt", id="windows-device-with-extension"),
        pytest.param("COM1", id="windows-com-port"),
        pytest.param("trailing.", id="trailing-dot"),
        pytest.param("trailing ", id="trailing-space"),
        pytest.param("a/b\\c:d", id="separators"),
        pytest.param("..", id="parent"),
        pytest.param(".", id="current"),
        pytest.param("", id="empty"),
    ],
)
@pytest.mark.parametrize("field", ["group", "name", "namespace"])
async def test_snapshot_round_trips_any_name_without_leaving_the_root(tmp_path: Path, field: str, name: str) -> None:
    root = tmp_path / "root"
    key = msgspec.structs.replace(_key(), **{field: name})
    store = FileStorage(root)

    await store.save_snapshot(key, b'"data"')

    assert await store.load_snapshot(key) == b'"data"'
    assert [path.name for path in tmp_path.iterdir()] == ["root"]
    assert max(len(path.name.encode()) for path in root.rglob("*")) <= 255


@pytest.mark.anyio
async def test_empty_group_and_name_do_not_share_a_file_with_other_keys(tmp_path: Path) -> None:
    keys = [_key(group="", name="a"), _key(group="a", name=""), _key(group="", name=""), _key(group="a", name="a")]
    store = FileStorage(tmp_path)

    for index, key in enumerate(keys):
        await store.save_snapshot(key, str(index).encode())

    assert [await store.load_snapshot(key) for key in keys] == [b"0", b"1", b"2", b"3"]


@pytest.mark.anyio
async def test_empty_and_public_namespace_share_snapshot_and_failover(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)
    override = tmp_path / "failover/public/config/DEFAULT_GROUP/app.yaml"
    override.parent.mkdir(parents=True)
    override.write_bytes(b"override")

    await store.save_snapshot(_key(namespace=""), b'"data"')

    assert await store.load_snapshot(_key(namespace="public")) == b'"data"'
    assert await store.load_failover(_key(namespace="")) == b"override"


@pytest.mark.anyio
async def test_snapshots_of_config_and_naming_with_the_same_name_stay_separate(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)

    await store.save_snapshot(_key("config", name="x"), b'"config"')
    await store.save_snapshot(_key("naming", name="x"), b'"naming"')

    assert await store.load_snapshot(_key("config", name="x")) == b'"config"'
    assert await store.load_snapshot(_key("naming", name="x")) == b'"naming"'


@pytest.mark.anyio
async def test_the_snapshot_file_holds_the_key_and_the_data_as_readable_json(tmp_path: Path) -> None:
    data = b'{"content":"a: 1","md5":"x"}'
    store = FileStorage(tmp_path)

    await store.save_snapshot(_key(namespace=""), data)

    assert json.loads(_only_file(tmp_path).read_bytes()) == {
        "key": {"module": "config", "namespace": "public", "group": "DEFAULT_GROUP", "name": "app.yaml"},
        "data": {"content": "a: 1", "md5": "x"},
    }
    assert await store.load_snapshot(_key(namespace="")) == data


@pytest.mark.anyio
async def test_data_that_is_not_json_is_not_saved_and_the_old_snapshot_stays(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"old"')

    with caplog.at_level(logging.WARNING):
        await store.save_snapshot(_key(), b"\x00 not json")

    assert [record.levelno for record in caplog.records] == [logging.WARNING]
    assert await store.load_snapshot(_key()) == b'"old"'


@pytest.mark.anyio
async def test_load_of_missing_key_returns_none(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)

    assert await store.load_snapshot(_key()) is None
    assert await store.load_failover(_key("naming")) is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("key", "relative", "content"),
    [
        pytest.param(_key(), "ns/config/DEFAULT_GROUP/app.yaml", b"key: override\n", id="config-is-raw-content"),
        pytest.param(_key("naming", name="orders"), "ns/naming/DEFAULT_GROUP/orders.json", b"[]", id="naming-is-json"),
        pytest.param(_key(namespace=""), "public/config/DEFAULT_GROUP/app.yaml", b"x", id="empty-namespace-is-public"),
        pytest.param(
            _key(group="my group", name="数据.yaml"), "ns/config/my group/数据.yaml", b"u", id="spaces-and-unicode"
        ),
        pytest.param(_key(name="a/b:c"), "ns/config/DEFAULT_GROUP/a%2Fb%3Ac", b"e", id="separators-are-escaped"),
        pytest.param(_key(name="100%"), "ns/config/DEFAULT_GROUP/100%25", b"p", id="percent-is-escaped"),
    ],
)
async def test_failover_finds_the_file_an_operator_writes_at_the_documented_path(
    tmp_path: Path, key: StorageKey, relative: str, content: bytes
) -> None:
    target = tmp_path / "failover" / relative
    target.parent.mkdir(parents=True)
    target.write_bytes(content)
    store = FileStorage(tmp_path)

    assert await store.load_failover(key) == content


@pytest.mark.anyio
@pytest.mark.parametrize(
    "key",
    [
        pytest.param(_key(group="..", name="secret"), id="parent-group"),
        pytest.param(_key(group="", name="secret"), id="empty-group"),
        pytest.param(_key(name=""), id="empty-name"),
        pytest.param(_key(name="secret."), id="trailing-dot"),
        pytest.param(_key(name="NUL"), id="windows-device"),
        pytest.param(_key(name="n" * 300), id="too-long"),
    ],
)
async def test_failover_of_a_name_that_cannot_be_a_file_is_none(tmp_path: Path, key: StorageKey) -> None:
    (tmp_path / "failover/ns").mkdir(parents=True)
    (tmp_path / "failover/ns/secret").write_bytes(b"outside")
    (tmp_path / "failover/ns/config").mkdir()
    (tmp_path / "failover/ns/config/secret").write_bytes(b"collapsed")
    store = FileStorage(tmp_path)

    assert await store.load_failover(key) is None


@pytest.mark.anyio
async def test_snapshots_and_failover_are_separate_trees(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)

    await store.save_snapshot(_key(), b'"snapshot"')

    assert await store.load_failover(_key()) is None


@pytest.mark.anyio
@pytest.mark.parametrize("damage", ["truncated", "garbage", "empty", "wrong-shape"])
async def test_damaged_snapshot_loads_as_none(tmp_path: Path, damage: str) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"data"')
    path = _only_file(tmp_path)
    damaged = {
        "truncated": path.read_bytes()[:-8],
        "garbage": b"\x00\xff not json",
        "empty": b"",
        "wrong-shape": b'{"content": "data"}',
    }[damage]
    path.write_bytes(damaged)

    assert await store.load_snapshot(_key()) is None


@pytest.mark.anyio
async def test_snapshot_file_of_another_key_loads_as_none(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(name="a"), b'"a data"')
    file_a = _only_file(tmp_path)
    await store.save_snapshot(_key(name="b"), b'"b data"')
    (file_b,) = set(_files(tmp_path)) - {file_a}
    file_b.write_bytes(file_a.read_bytes())

    assert await store.load_snapshot(_key(name="b")) is None
    assert await store.load_snapshot(_key(name="a")) == b'"a data"'


@pytest.mark.anyio
async def test_unreadable_snapshot_loads_as_none_with_warning(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"data"')
    path = _only_file(tmp_path)
    path.unlink()
    path.mkdir()

    with caplog.at_level(logging.WARNING):
        loaded = await store.load_snapshot(_key())

    assert loaded is None
    assert [record.levelno for record in caplog.records] == [logging.WARNING]


@pytest.mark.anyio
async def test_save_replaces_the_snapshot_and_leaves_no_temp_file(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)

    await store.save_snapshot(_key(), b'"old"')
    await store.save_snapshot(_key(), b'"new"')

    assert await store.load_snapshot(_key()) == b'"new"'
    assert [path.name for path in _only_file(tmp_path).parent.iterdir()] == [_only_file(tmp_path).name]


@_posix_only
@pytest.mark.anyio
async def test_save_never_rewrites_the_file_a_reader_has_open(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"old"')

    with _only_file(tmp_path).open("rb") as reader:
        before = reader.read()
        reader.seek(0)
        await store.save_snapshot(_key(), b'"new"')
        after = reader.read()

    assert after == before
    assert await store.load_snapshot(_key()) == b'"new"'


@pytest.mark.anyio
async def test_failed_replace_logs_a_warning_and_removes_the_temp_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"old"')
    path = _only_file(tmp_path)
    path.unlink()
    (path / "blocker").mkdir(parents=True)

    with caplog.at_level(logging.WARNING):
        await store.save_snapshot(_key(), b'"new"')

    assert [record.levelno for record in caplog.records] == [logging.WARNING]
    assert [entry.name for entry in path.parent.iterdir()] == [path.name]


@_posix_only
@pytest.mark.anyio
async def test_failed_write_logs_a_warning_and_keeps_the_old_snapshot(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = FileStorage(tmp_path)
    await store.save_snapshot(_key(), b'"old"')
    directory = _only_file(tmp_path).parent
    directory.chmod(0o500)

    try:
        with caplog.at_level(logging.WARNING):
            await store.save_snapshot(_key(), b'"new"')
    finally:
        directory.chmod(0o700)

    assert [record.levelno for record in caplog.records] == [logging.WARNING]
    assert await store.load_snapshot(_key()) == b'"old"'


@pytest.mark.anyio
async def test_save_under_a_file_instead_of_a_directory_logs_instead_of_raising(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    (tmp_path / "snapshot").write_bytes(b"not a directory")
    store = FileStorage(tmp_path)

    with caplog.at_level(logging.WARNING):
        await store.save_snapshot(_key(), b'"x"')

    assert [record.levelno for record in caplog.records] == [logging.WARNING]


@pytest.mark.anyio
async def test_concurrent_saves_of_one_key_never_expose_a_mixed_value(tmp_path: Path) -> None:
    store = FileStorage(tmp_path)
    payloads = [b'"' + bytes([value]) * 200_000 + b'"' for value in b"ab"]
    seen: list[bytes | None] = []
    writers_done = anyio.Event()

    async def save_repeatedly(data: bytes) -> None:
        for _ in range(8):
            await store.save_snapshot(_key(), data)

    async def read_until_done() -> None:
        while not writers_done.is_set():
            seen.append(await store.load_snapshot(_key()))

    with anyio.fail_after(30):
        async with anyio.create_task_group() as readers:
            readers.start_soon(read_until_done)
            async with anyio.create_task_group() as writers:
                for data in payloads:
                    writers.start_soon(save_repeatedly, data)
            writers_done.set()

    assert await store.load_snapshot(_key()) in payloads
    assert [value for value in seen if value is not None and value not in payloads] == []
    assert len(list(_only_file(tmp_path).parent.iterdir())) == 1


def test_repr_names_the_root(tmp_path: Path) -> None:
    assert repr(FileStorage(tmp_path)) == f"FileStorage({str(tmp_path)!r})"
