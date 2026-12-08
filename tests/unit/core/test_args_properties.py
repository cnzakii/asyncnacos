"""Properties of the validation of the arguments of a client."""

import contextlib
import math
import re
from typing import Any

from hypothesis import example, given
from hypothesis import strategies as st

from asyncnacos.core.args import Settings

_NAMESPACES = st.text(alphabet=st.one_of(st.sampled_from("aZ09_.:- \n/"), st.characters()), max_size=6)
_PATHS = st.text(alphabet=st.sampled_from("/ab?#. \n"), max_size=8)
_NUMBERS = st.integers(-70000, 70000) | st.sampled_from([-65536, -65535, 65535, 65536])
_BAD_TYPES = st.sampled_from([None, b"x", [], object()])


def _rejected(**arguments: Any) -> str | None:
    """The message of the ValueError that the arguments raise, or None when they are accepted."""
    try:
        Settings.from_args(servers=["h"], **arguments)
    except ValueError as error:
        return str(error)
    return None


@given(offset=_NUMBERS)
@example(offset=-1000)
@example(offset=-65535)
def test_the_grpc_port_offset_is_accepted_exactly_from_minus_to_plus_65535(offset: int) -> None:
    message = _rejected(grpc_port_offset=offset)

    if -65535 <= offset <= 65535:
        assert message is None
        assert Settings.from_args(servers=["h"], grpc_port_offset=offset).grpc_port_offset == offset
    else:
        assert message is not None
        assert "grpc_port_offset" in message


@given(timeout=st.floats() | st.integers() | st.sampled_from([0, 0.0, -0.0, math.inf, math.nan]))
def test_the_timeout_is_accepted_exactly_when_it_is_positive(timeout: float) -> None:
    message = _rejected(timeout=timeout)

    assert (message is None) is (timeout > 0)
    assert message is None or "timeout" in message


@given(namespace=_NAMESPACES)
def test_the_namespace_is_accepted_exactly_when_it_holds_only_letters_digits_and_four_marks(namespace: str) -> None:
    message = _rejected(namespace=namespace)

    assert (message is None) is all(char.isalnum() or char in "_-.:" for char in namespace)
    assert message is None or "namespace" in message


@given(path=_PATHS)
def test_the_context_path_is_accepted_exactly_when_it_is_empty_or_made_of_segments_after_a_slash(path: str) -> None:
    message = _rejected(context_path=path)
    segments = path.split("/")[1:]

    expected = path == "" or (
        path.startswith("/") and all(segment != "" and not re.search(r"[?#\s]", segment) for segment in segments)
    )
    assert (message is None) is expected
    assert message is None or "context_path" in message


@given(
    field=st.sampled_from(
        ["namespace", "timeout", "grpc_port_offset", "context_path", "http_scheme", "auth", "storage", "backoff"]
    ),
    value=_BAD_TYPES,
)
def test_a_value_of_the_wrong_type_raises_value_error_naming_the_field(field: str, value: object) -> None:
    message = _rejected(**{field: value})

    # None is the valid "not given" of the fields that take it.
    if value is None and field in {"http_scheme", "auth", "storage"}:
        assert message is None
    else:
        assert message is not None
        assert field in message


@given(
    name=st.text(min_size=1, max_size=8).filter(
        lambda name: name not in Settings.__struct_fields__ and name != "servers"
    )
)
def test_an_unknown_argument_raises_value_error_naming_it(name: str) -> None:
    message = _rejected(**{name: 1})

    assert message is not None
    assert name in message


@given(servers=st.lists(st.text(max_size=12), max_size=3))
def test_any_list_of_server_strings_gives_settings_or_value_error(servers: list[str]) -> None:
    with contextlib.suppress(ValueError):
        Settings.from_args(servers=servers)
