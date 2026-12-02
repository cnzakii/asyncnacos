import anyio
import pytest

from asyncnacos.core.fuzzy import ChangeKind, Matches, pattern_matches, server_pattern
from asyncnacos.exceptions import UnsupportedError

pytestmark = pytest.mark.anyio


def test_the_pattern_spells_the_empty_namespace_public() -> None:
    assert (server_pattern("", "g*", "d"), server_pattern("dev", "*", "*x*")) == ("public>>g*>>d", "dev>>*>>*x*")


@pytest.mark.parametrize(
    ("watched", "name", "expected"),
    [
        pytest.param("public>>g>>app", "app", True, id="exact"),
        pytest.param("public>>g>>app", "app2", False, id="exact-other"),
        pytest.param("public>>g>>*", "anything", True, id="any"),
        pytest.param("public>>g>>app*", "app.yaml", True, id="prefix"),
        pytest.param("public>>g>>*.yaml", "app.yaml", True, id="suffix"),
        pytest.param("public>>g>>*.yaml", "app.yml", False, id="suffix-other"),
        pytest.param("public>>g>>*pp*", "app.yaml", True, id="infix"),
        pytest.param("public>>g>>a*l", "al", False, id="inner-star"),
        pytest.param("dev>>g>>app", "app", False, id="other-namespace"),
    ],
)
def test_a_pattern_matches_as_the_server_matches(watched: str, name: str, expected: bool) -> None:
    assert pattern_matches(watched, namespace="", group="g", name=name) is expected


async def test_a_reader_gets_the_current_keys_as_added_then_each_change() -> None:
    matches: Matches[str] = Matches()
    matches.update(added=["b", "a"])
    events: list[tuple[ChangeKind, str]] = []

    with anyio.fail_after(5):
        reader = matches.events()
        events += [await anext(reader), await anext(reader)]
        matches.update(added=["c"], removed=["a"])
        events += [await anext(reader), await anext(reader)]
        matches.close()
        events += [event async for event in reader]

    assert events == [("added", "a"), ("added", "b"), ("added", "c"), ("removed", "a")]


async def test_a_slow_reader_gets_one_event_per_key_and_none_for_a_key_that_came_and_went() -> None:
    matches: Matches[str] = Matches()
    reader = matches.events()

    for added, removed in [(["a", "b"], []), (["c"], ["a"]), ([], ["c"]), (["a"], [])]:
        matches.update(added=added, removed=removed)
    matches.close()

    assert [event async for event in reader] == [("added", "a"), ("added", "b")]


async def test_fail_ends_every_reader_with_the_error_after_its_events() -> None:
    matches: Matches[str] = Matches()
    matches.update(added=["a"])
    error = UnsupportedError("gone")
    reader = matches.events()

    matches.fail(error)
    first = await anext(reader)
    with pytest.raises(UnsupportedError) as caught:
        await anext(reader)

    assert (first, caught.value) == (("added", "a"), error)
