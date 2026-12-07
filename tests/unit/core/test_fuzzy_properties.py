"""Properties of the patterns of fuzzy watches and of the keys that match one."""

import re

import anyio
from hypothesis import example, given
from hypothesis import strategies as st
from support.tasks import wait_all_tasks_blocked

from asyncnacos.core.fuzzy import ChangeKind, Matches, pattern_matches, server_pattern

# Two letters make a value of the pattern, or a part of it, as likely as not.
_LETTERS = st.text(alphabet="ab", max_size=3)
_NAMESPACES = st.sampled_from(["", "public", "dev", "Public"])


@st.composite
def _patterns(draw: st.DrawFn) -> str:
    """A pattern of one of the five forms: exact, `*`, `prefix*`, `*suffix` or `*infix*`."""
    core = draw(_LETTERS)
    if core == "":
        return draw(st.just("*") | st.just(""))
    return draw(st.sampled_from(["{}", "{}*", "*{}", "*{}*"])).format(core)


def _reference(pattern: str, value: str) -> bool:
    """The pattern as a regular expression: each star stands for any text."""
    return re.fullmatch(".*".join(map(re.escape, pattern.split("*"))), value, re.DOTALL) is not None


@given(namespace=_NAMESPACES, group=_patterns(), name=_patterns())
def test_the_pattern_of_the_server_has_the_namespace_the_group_and_the_name_in_order(
    namespace: str, group: str, name: str
) -> None:
    assert server_pattern(namespace, group, name).split(">>") == [namespace or "public", group, name]


@given(
    namespace=_NAMESPACES,
    group=_patterns() | st.just("*"),
    name=_patterns() | st.just("*"),
    other_namespace=_NAMESPACES | st.none(),
    value_group=_LETTERS,
    value_name=_LETTERS,
)
@example(namespace="", group="*", name="*a", other_namespace=None, value_group="", value_name="ab")
@example(namespace="", group="*", name="a*", other_namespace=None, value_group="", value_name="ba")
@example(namespace="", group="*", name="*a*", other_namespace=None, value_group="", value_name="bab")
@example(namespace="", group="*", name="*a*", other_namespace=None, value_group="", value_name="bb")
def test_a_pattern_matches_what_the_reference_matches(
    namespace: str, group: str, name: str, other_namespace: str | None, value_group: str, value_name: str
) -> None:
    watched = server_pattern(namespace, group, name)
    resource_namespace = namespace if other_namespace is None else other_namespace

    expected = (
        (namespace or "public") == (resource_namespace or "public")
        and _reference(group, value_group)
        and _reference(name, value_name)
    )

    assert pattern_matches(watched, namespace=resource_namespace, group=value_group, name=value_name) is expected


@given(namespace=_NAMESPACES, group=_LETTERS, name=_LETTERS)
def test_a_pattern_of_a_resource_that_is_not_a_pattern_matches_that_resource_only(
    namespace: str, group: str, name: str
) -> None:
    watched = server_pattern(namespace, group, name)

    assert pattern_matches(watched, namespace=namespace, group=group, name=name)
    assert not pattern_matches(watched, namespace=namespace, group=group + "x", name=name)
    assert not pattern_matches(watched, namespace=namespace, group=group, name="x" + name)


@given(namespace=_NAMESPACES, group=_LETTERS, name=_LETTERS, before=_LETTERS, after=_LETTERS)
def test_stars_match_any_text_around_what_they_enclose(
    namespace: str, group: str, name: str, before: str, after: str
) -> None:
    anywhere = server_pattern(namespace, "*", "*")
    around = server_pattern(namespace, f"*{group}*", f"*{name}*")

    assert pattern_matches(anywhere, namespace=namespace, group=group, name=name)
    assert pattern_matches(around, namespace=namespace, group=before + group + after, name=before + name + after)


_KEYS = st.sampled_from("abcdef")
_CHANGES = st.lists(st.tuples(st.sets(_KEYS), st.sets(_KEYS)), max_size=12)
_STEPS = st.lists(st.booleans(), min_size=12, max_size=12)


@given(changes=_CHANGES)
def test_the_keys_after_updates_are_each_added_set_minus_each_removed_set_in_order(
    changes: list[tuple[set[str], set[str]]],
) -> None:
    matches: Matches[str] = Matches()
    expected: set[str] = set()

    for added, removed in changes:
        matches.update(added=added, removed=removed)
        expected = (expected | added) - removed

        assert matches.keys == expected


@given(changes=_CHANGES, settles=_STEPS, late=st.integers(0, 12))
def test_a_reader_sees_only_keys_that_matched_at_some_moment_each_change_once_and_ends_with_the_keys(
    changes: list[tuple[set[str], set[str]]], settles: list[bool], late: int
) -> None:
    async def run() -> None:
        matches: Matches[str] = Matches()
        events: dict[str, list[tuple[ChangeKind, str]]] = {"early": [], "late": []}
        moments = [frozenset[str]()]
        known = {"early": set[str](), "late": set[str]()}

        async def read(name: str) -> None:
            async for kind, key in matches.events():
                # Each event is a change: an added key was not known, a removed key was.
                assert (key in known[name]) is (kind == "removed")
                known[name] ^= {key}
                events[name].append((kind, key))

        async with anyio.create_task_group() as task_group:
            task_group.start_soon(read, "early")
            await wait_all_tasks_blocked()
            for index, ((added, removed), settle) in enumerate(zip(changes, settles, strict=False)):
                if index == late:
                    task_group.start_soon(read, "late")
                matches.update(added=added, removed=removed)
                moments.append(matches.keys)
                if settle:
                    await wait_all_tasks_blocked()
                    # A reader that waited has caught up with the keys.
                    assert known["early"] == matches.keys
            matches.close()

        assert known["early"] == matches.keys
        assert known["late"] == matches.keys or late >= len(changes)
        reported = {key for _, key in events["early"] + events["late"]}
        assert reported <= set().union(*moments)

    anyio.run(run)
