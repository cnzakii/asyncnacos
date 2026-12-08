"""Properties of the validation of the configuration models: it accepts what the docstrings allow and nothing else."""

import msgspec
from hypothesis import given
from hypothesis import strategies as st

from asyncnacos.config.models import DEFAULT_GROUP, ConfigDraft, ConfigItem, ConfigKey, ConfigPattern

_MARKS = "_.:-"
# Mostly the characters on the border of the rules, among any others.
_TEXTS = st.text(
    alphabet=st.one_of(
        st.sampled_from(
            f"aZ09{_MARKS} \n\t*@>/\N{LATIN SMALL LETTER E WITH ACUTE}\N{CJK UNIFIED IDEOGRAPH-4E2D}\N{ARABIC-INDIC DIGIT ZERO}"
        ),
        st.characters(),
    ),
    max_size=8,
)
_ASCII = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
_NAMES = st.text(alphabet=_ASCII + _MARKS, min_size=1, max_size=128)


def _is_name(text: str, *, longest: int = 128) -> bool:
    """A data id or group is not blank, of at most `longest` ASCII letters, digits and `_-.:` only."""
    return text != "" and len(text) <= longest and all(char in _ASCII or char in _MARKS for char in text)


def _is_pattern(text: str) -> bool:
    """A pattern is `*`, or a name with at most one `*` before it and one after it."""
    return text == "*" or (len(text) <= 256 and _is_name(text.removeprefix("*").removesuffix("*"), longest=256))


def _accepts(type_: type, **fields: object) -> bool:
    try:
        msgspec.convert(fields, type_)
    except msgspec.ValidationError:
        return False
    return True


@given(data_id=_TEXTS, group=_TEXTS)
def test_a_key_is_valid_exactly_when_its_data_id_and_group_are_names(data_id: str, group: str) -> None:
    assert _accepts(ConfigKey, data_id=data_id, group=group) is (_is_name(data_id, longest=256) and _is_name(group))


@given(data_id=_NAMES, group=_NAMES)
def test_a_key_of_names_is_valid_and_survives_the_trip_through_builtins(data_id: str, group: str) -> None:
    key = ConfigKey(data_id=data_id, group=group)

    assert msgspec.convert(msgspec.to_builtins(key), ConfigKey) == key


@given(data_id=_NAMES)
def test_the_group_of_a_key_is_the_default_group_unless_given(data_id: str) -> None:
    assert msgspec.convert({"data_id": data_id}, ConfigKey).group == DEFAULT_GROUP


@given(data_id=_TEXTS, group=_TEXTS)
def test_a_pattern_is_valid_exactly_when_it_is_a_name_with_stars_at_its_ends(data_id: str, group: str) -> None:
    assert _accepts(ConfigPattern, data_id=data_id, group=group) is (_is_pattern(data_id) and _is_pattern(group))


@given(
    data_id=_NAMES,
    group=_NAMES,
    content=st.text(max_size=8),
    type_=st.none() | st.text(max_size=4),
    data_key=st.none() | st.text(max_size=4),
)
def test_a_draft_is_valid_exactly_when_its_content_is_not_blank(
    data_id: str, group: str, content: str, type_: str | None, data_key: str | None
) -> None:
    fields = {"data_id": data_id, "group": group, "content": content, "type": type_, "encrypted_data_key": data_key}

    assert _accepts(ConfigDraft, **fields) is any(not char.isspace() for char in content)


@given(data_id=_TEXTS, group=_TEXTS, content=st.text(max_size=8))
def test_a_draft_needs_a_valid_key_as_well(data_id: str, group: str, content: str) -> None:
    valid = (_is_name(data_id) and _is_name(group)) and any(not char.isspace() for char in content)

    assert _accepts(ConfigDraft, data_id=data_id, group=group, content=content) is valid


@given(data_id=_NAMES, group=_NAMES)
def test_the_key_of_an_item_and_of_a_draft_name_their_data_id_and_group(data_id: str, group: str) -> None:
    item = ConfigItem(data_id=data_id, group=group, content="c", md5="m")
    draft = ConfigDraft(data_id=data_id, group=group, content="c")

    assert item.key == draft.key == ConfigKey(data_id=data_id, group=group)
