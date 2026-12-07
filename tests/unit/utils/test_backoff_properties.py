"""Properties of the delays of Backoff."""

import itertools
import math
from unittest import mock

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from asyncnacos.utils.backoff import Backoff


def _floats(low: float, high: float) -> st.SearchStrategy[float]:
    return st.floats(low, high, allow_nan=False, allow_infinity=False)


@st.composite
def _backoffs(draw: st.DrawFn) -> Backoff:
    initial = draw(_floats(1e-6, 100))
    return Backoff(
        initial=initial,
        multiplier=draw(_floats(1, 10)),
        maximum=draw(_floats(initial, 1000)),
        jitter=draw(_floats(0, 0.99)),
    )


@given(backoff=_backoffs())
def test_every_delay_is_within_the_jitter_of_the_first_delay_and_of_the_maximum(backoff: Backoff) -> None:
    low = backoff.initial * (1 - backoff.jitter)
    high = backoff.maximum * (1 + backoff.jitter)

    delays = list(itertools.islice(backoff.delays(), 50))

    assert all(low * (1 - 1e-9) <= delay <= high * (1 + 1e-9) for delay in delays)


@given(backoff=_backoffs(), draws=st.data())
def test_the_delays_without_their_jitter_grow_from_the_initial_delay_to_the_maximum(
    backoff: Backoff, draws: st.DataObject
) -> None:
    factors: list[float] = []

    def uniform(low: float, high: float) -> float:
        factors.append(draws.draw(st.sampled_from([low, high]) | _floats(low, high)))
        return factors[-1]

    with mock.patch("asyncnacos.utils.backoff.random.uniform", uniform):
        delays = list(itertools.islice(backoff.delays(), 300))

    assert all(1 - backoff.jitter <= factor <= 1 + backoff.jitter for factor in factors)
    steady = [delay / factor for delay, factor in zip(delays, factors, strict=True)]
    assert steady == pytest.approx(sorted(steady))
    assert steady[0] == pytest.approx(backoff.initial)
    assert all(delay <= backoff.maximum * (1 + 1e-9) for delay in steady)
    if backoff.multiplier >= 1.1 or backoff.initial == backoff.maximum:
        assert steady[-1] == pytest.approx(backoff.maximum)


_NUMBERS = st.sampled_from([0.0, 0.1, 1.0, 5.0, -1.0, math.nan, math.inf, -math.inf]) | st.floats()
_RANGES = {
    "initial": lambda value: 0 < value <= 5.0,
    "multiplier": lambda value: value >= 1,
    "maximum": lambda value: value >= 0.1,
    "jitter": lambda value: 0 <= value < 1,
}
_NAN_MULTIPLIER = pytest.mark.xfail(
    strict=True, reason="Backoff accepts multiplier=nan, because `nan < 1` is false, and then every delay is nan"
)


@pytest.mark.parametrize(
    "field",
    [
        "initial",
        pytest.param("multiplier", marks=_NAN_MULTIPLIER),
        "maximum",
        "jitter",
    ],
)
@given(value=_NUMBERS)
@example(value=math.nan)
def test_a_number_is_accepted_exactly_when_it_is_in_the_documented_range_of_its_field(field: str, value: float) -> None:
    numbers = {"initial": 0.1, "multiplier": 2.0, "maximum": 5.0, "jitter": 0.2, field: value}

    try:
        Backoff(**numbers)
    except ValueError:
        assert not _RANGES[field](value)
    else:
        assert _RANGES[field](value)
