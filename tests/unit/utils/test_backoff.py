import itertools

import pytest

from asyncnacos.utils.backoff import Backoff


def test_delays_grow_by_multiplier_until_maximum_without_jitter() -> None:
    backoff = Backoff(initial=0.1, multiplier=2.0, maximum=0.5, jitter=0.0)

    delays = list(itertools.islice(backoff.delays(), 5))

    assert delays == pytest.approx([0.1, 0.2, 0.4, 0.5, 0.5])


def test_delays_stay_within_jitter_band() -> None:
    backoff = Backoff(initial=1.0, multiplier=1.0, maximum=1.0, jitter=0.2)

    delays = list(itertools.islice(backoff.delays(), 200))

    assert all(0.8 <= delay <= 1.2 for delay in delays)


@pytest.mark.parametrize(
    "arguments",
    [{"initial": 0}, {"initial": 6.0, "maximum": 5.0}, {"multiplier": 0.5}, {"jitter": 1.0}],
    ids=["zero-initial", "initial-above-maximum", "shrinking", "full-jitter"],
)
def test_rejects_invalid_policy(arguments: dict[str, float]) -> None:
    with pytest.raises(ValueError, match="Backoff needs"):
        Backoff(**arguments)
