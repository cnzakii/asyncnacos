import msgspec
import pytest

from asyncnacos.config.models import ConfigDraft, ConfigItem, ConfigKey, ConfigPattern


@pytest.mark.parametrize(
    "data_id",
    [
        pytest.param("", id="empty"),
        pytest.param(" ", id="blank"),
        pytest.param("a b", id="space"),
        pytest.param("a/b", id="slash"),
        pytest.param("a+b", id="plus"),
        pytest.param("a\n", id="newline"),
    ],
)
def test_a_data_id_or_group_outside_letters_digits_and_four_marks_is_refused(data_id: str) -> None:
    with pytest.raises(msgspec.ValidationError, match=r"\$\.data_id"):
        msgspec.convert({"data_id": data_id}, ConfigKey)
    with pytest.raises(msgspec.ValidationError, match=r"\$\.group"):
        msgspec.convert({"data_id": "d", "group": data_id}, ConfigKey)


def test_ascii_letters_digits_and_the_marks_are_accepted_and_other_letters_refused_as_by_the_server() -> None:
    key = msgspec.convert({"data_id": "app-1_a.b:c"}, ConfigKey)

    assert key == ConfigKey(data_id="app-1_a.b:c", group="DEFAULT_GROUP")
    with pytest.raises(msgspec.ValidationError, match=r"\$\.data_id"):
        msgspec.convert({"data_id": "应用"}, ConfigKey)


def test_blank_content_is_refused() -> None:
    with pytest.raises(msgspec.ValidationError, match=r"\$\.content"):
        msgspec.convert({"data_id": "d", "content": " \n"}, ConfigDraft)


def test_a_pattern_may_hold_stars_but_nothing_else_beyond_a_name() -> None:
    accepted = msgspec.convert({"data_id": "*app*"}, ConfigPattern)

    with pytest.raises(msgspec.ValidationError, match=r"\$\.group"):
        msgspec.convert({"data_id": "a", "group": "a>>b"}, ConfigPattern)
    assert accepted == ConfigPattern(data_id="*app*", group="*")


@pytest.mark.parametrize("pattern", ["app", "*", "app*", "*app", "*app*"])
def test_a_pattern_is_exact_or_has_a_star_alone_before_or_after_a_name(pattern: str) -> None:
    assert msgspec.convert({"data_id": pattern, "group": pattern}, ConfigPattern).data_id == pattern


@pytest.mark.parametrize("pattern", ["a*b", "**", "*a*b*", "a**"])
def test_a_pattern_with_a_star_inside_the_name_is_refused(pattern: str) -> None:
    with pytest.raises(ValueError, match=r"\$\.data_id"):
        msgspec.convert({"data_id": pattern}, ConfigPattern)
    with pytest.raises(ValueError, match=r"\$\.group"):
        msgspec.convert({"data_id": "a", "group": pattern}, ConfigPattern)


def test_an_item_names_its_key() -> None:
    item = ConfigItem(data_id="d", group="g", content="c", md5="m")

    assert item.key == ConfigKey(data_id="d", group="g")
