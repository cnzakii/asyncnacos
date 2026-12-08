"""Properties of the files of FileStorage: any key round-trips, keys never share a file, failover names are as documented."""

import contextlib
import itertools
import json
import re
import tempfile
import unicodedata
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import anyio
import msgspec
from hypothesis import example, given
from hypothesis import strategies as st

from asyncnacos.storage import FileStorage, StorageKey

# Names on the border of what a file system takes: separators, reserved names, case and normalization variants,
# dots and spaces at the end, escapes that look like ours, and names near the limit of 255 bytes.
_NASTY_NAMES = [
    "",
    ".",
    "..",
    "CON",
    "con",
    "nul.txt",
    "Com1",
    "LPT9.x",
    "COM10",
    "a.",
    "a ",
    " a",
    "a/b",
    "a\\b",
    "a:b",
    "a%2Fb",
    "a/b%",
    "100%",
    "A",
    "a",
    "\N{LATIN SMALL LETTER E WITH ACUTE}",
    "e\N{COMBINING ACUTE ACCENT}",
    "\N{LATIN SMALL LETTER SHARP S}",
    "ss",
    "\N{LATIN CAPITAL LETTER I WITH DOT ABOVE}",
    "i\N{COMBINING DOT ABOVE}",
    "\N{LATIN SMALL LETTER DOTLESS I}",
    "I",
    "DEFAULT_GROUP",
    "public",
    "\N{CJK UNIFIED IDEOGRAPH-6570}" * 85,
    "\N{CJK UNIFIED IDEOGRAPH-6570}" * 86,
    "n" * 255,
    "n" * 256,
    "a\x00b",
    "a\nb",
    '?*<>|"',
]
_NASTY = st.sampled_from(_NASTY_NAMES)
# Assigned characters of the basic plane, which every file system takes, and never a lone surrogate, which
# FileStorage refuses.
_TEXT = st.text(st.characters(max_codepoint=0xFFFF, exclude_categories=["Cs", "Cn", "Co"]), max_size=6)
_SMALL = st.text(alphabet="aA_/%", max_size=3)  # Many of them differ in nothing but case or a separator.
_FIELDS = _NASTY | _TEXT | _SMALL
_MODULES = st.sampled_from(["config", "naming"])
_ANYWHERE = st.builds(StorageKey, module=_MODULES, namespace=_FIELDS, group=_FIELDS, name=_FIELDS)
_NEARBY = st.builds(
    StorageKey,
    module=_MODULES,
    namespace=st.sampled_from(["", "public", "ns"]),
    group=st.sampled_from(["g", "G"]),
    name=_SMALL | _NASTY,
)
_KEYS = _ANYWHERE | _NEARBY
_JSON = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(-(2**63), 2**63 - 1)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3),
    max_leaves=6,
)
_DATA = st.builds(
    lambda value, indent, ascii_: json.dumps(value, indent=indent, ensure_ascii=ascii_).encode(),
    _JSON,
    st.none() | st.just(2),
    st.booleans(),
)


def _canonical(key: StorageKey) -> StorageKey:
    return msgspec.structs.replace(key, namespace=key.namespace or "public")


def _folded(key: StorageKey) -> tuple[str, ...]:
    """The key as a file system that ignores case and normalization would see it."""
    key = _canonical(key)
    return tuple(
        unicodedata.normalize("NFKD", part).casefold() for part in (key.module, key.namespace, key.group, key.name)
    )


def _files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_file())


@given(keys=st.lists(_KEYS, min_size=1, max_size=6, unique_by=_canonical), data=st.lists(_DATA, min_size=6, max_size=6))
def test_every_key_saves_and_loads_its_own_snapshot_in_a_file_of_its_own(
    keys: list[StorageKey], data: list[bytes]
) -> None:
    async def run(root: Path) -> None:
        store = FileStorage(root)
        for key, document in zip(keys, data, strict=False):
            await store.save_snapshot(key, document)

        for key, document in zip(keys, data, strict=False):
            assert await store.load_snapshot(key) == document

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory) / "root")

        paths = _files(Path(directory) / "root")
        assert len(paths) == len(keys)
        names = [path.relative_to(directory) for path in paths]
        # Every name fits the file systems, and stays distinct where case and normalization do not count.
        assert all(0 < len(part.encode()) <= 255 for name in names for part in name.parts)
        assert len({tuple(part.casefold() for part in name.parts) for name in names}) == len(keys)


_VARIANTS = [
    str.swapcase,
    str.upper,
    str.lower,
    lambda text: text.replace("/", "_"),
    lambda text: text.replace("_", "/"),
    lambda text: text.replace("%", "%25"),
    lambda text: unicodedata.normalize("NFD", text),
    lambda text: unicodedata.normalize("NFC", text),
    lambda text: text + " ",
    lambda text: text + ".",
    lambda text: "%2F" + text,
]


@given(
    first=_KEYS,
    field=st.sampled_from(["namespace", "group", "name"]),
    variant=st.sampled_from(_VARIANTS),
    data=st.lists(_DATA, min_size=2, max_size=2),
)
def test_a_key_that_differs_from_another_in_case_or_spelling_has_a_snapshot_of_its_own_unless_it_is_the_same_key(
    first: StorageKey, field: str, variant: Callable[[str], str], data: list[bytes]
) -> None:
    second = msgspec.structs.replace(first, **{field: variant(getattr(first, field))})

    async def run(root: Path) -> None:
        store = FileStorage(root)
        await store.save_snapshot(first, data[0])
        await store.save_snapshot(second, data[1])

        assert await store.load_snapshot(second) == data[1]
        assert await store.load_snapshot(first) == (data[1] if _canonical(first) == _canonical(second) else data[0])
        assert len(_files(root)) == (1 if _canonical(first) == _canonical(second) else 2)

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory))


@given(key=_KEYS, data=_DATA, replacement=_DATA)
def test_the_last_snapshot_saved_is_the_one_loaded(key: StorageKey, data: bytes, replacement: bytes) -> None:
    async def run(root: Path) -> None:
        store = FileStorage(root)
        await store.save_snapshot(key, data)
        await store.save_snapshot(key, replacement)

        assert await store.load_snapshot(key) == replacement
        assert len(_files(root)) == 1

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory))


_UNPORTABLE = re.compile(r'[\x00-\x1f\x7f/\\:*?"<>|%]')
_DEVICES = {
    "con",
    "prn",
    "aux",
    "nul",
    *(f"com{digit}" for digit in range(10)),
    *(f"lpt{digit}" for digit in range(10)),
}


def _every_nasty_name(test: Callable[..., None]) -> Callable[..., None]:
    """Try each of the nasty names in each field of a key, whatever the examples that Hypothesis draws."""
    for module, field, name in itertools.product(("config", "naming"), ("namespace", "group", "name"), _NASTY_NAMES):
        fields = {"namespace": "ns", "group": "g", "name": "n", field: name}
        test = example(key=StorageKey(module=module, **fields), content=b"decoy")(test)
    return test


def _escape(text: str) -> str:
    return "".join(f"%{ord(char):02X}" if _UNPORTABLE.match(char) else char for char in text)


def _failover_file(root: Path, key: StorageKey) -> tuple[Path, bool]:
    """Where an operator puts the failover file of `key` by the documentation, and whether a file can have that name."""
    key = _canonical(key)
    suffix = ".json" if key.module == "naming" else ""
    names = [(key.namespace, ""), (key.group, ""), (key.name, suffix)]
    segments = [_escape(value) + ending for value, ending in names]
    stems = [segment.split(".")[0] for segment in segments]
    portable = all(
        value != ""
        and segment not in {".", ".."}
        and segment[-1] not in ". "
        and not (stem.isascii() and stem.lower() in _DEVICES)
        and len(segment.encode()) <= 255
        for (value, _), segment, stem in zip(names, segments, stems, strict=True)
    )
    namespace, group, name = segments
    return root / "failover" / namespace / key.module / group / name, portable


@given(key=_KEYS, content=st.binary(max_size=20))
@_every_nasty_name
def test_a_failover_file_at_the_documented_path_loads_and_a_name_that_cannot_be_a_file_name_loads_as_none(
    key: StorageKey, content: bytes
) -> None:
    async def run(root: Path) -> None:
        path, portable = _failover_file(root, key)
        # Where the name is not one, a file at the path that the escaping alone gives is a decoy that must stay unread.
        with contextlib.suppress(OSError):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)

        assert await FileStorage(root).load_failover(key) == (content if portable else None)

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory))


@given(written=_KEYS, asked=_KEYS, content=st.binary(min_size=1, max_size=20))
def test_a_failover_file_serves_no_key_but_its_own(written: StorageKey, asked: StorageKey, content: bytes) -> None:
    async def run(root: Path) -> None:
        path, portable = _failover_file(root, written)
        if not portable:
            return
        path.parent.mkdir(parents=True)
        path.write_bytes(content)

        loaded = await FileStorage(root).load_failover(asked)

        if _canonical(asked) == _canonical(written):
            assert loaded == content
        elif _folded(asked) == _folded(written):
            # A file system that ignores case or normalization serves the keys that differ in nothing else.
            assert loaded in (None, content)
        else:
            assert loaded is None

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory))


@given(key=_KEYS, field=st.sampled_from(["namespace", "group", "name"]), module=st.sampled_from(["config", "naming"]))
def test_a_field_that_is_not_unicode_text_raises_value_error(
    key: StorageKey, field: str, module: Literal["config", "naming"]
) -> None:
    key = msgspec.structs.replace(key, module=module, **{field: "a\ud800"})
    errors: list[Any] = []

    async def run(root: Path) -> None:
        store = FileStorage(root)
        for call in (store.load_snapshot(key), store.save_snapshot(key, b"1"), store.load_failover(key)):
            try:
                await call
            except ValueError as error:
                errors.append(error)

    with tempfile.TemporaryDirectory() as directory:
        anyio.run(run, Path(directory))

    assert len(errors) == 3
