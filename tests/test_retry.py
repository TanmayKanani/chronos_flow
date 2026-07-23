import random

import pytest

from chronosflow.models import RetryPolicy


def test_exponential_backoff_is_capped() -> None:
    policy = RetryPolicy(
        max_attempts=10,
        base_delay_seconds=2,
        max_delay_seconds=10,
        jitter=False,
    )
    assert [policy.delay_for(i) for i in range(1, 6)] == [2, 4, 8, 10, 10]


def test_full_jitter_stays_inside_cap() -> None:
    policy = RetryPolicy(base_delay_seconds=4, max_delay_seconds=20, jitter=True)
    delay = policy.delay_for(3, random.Random(7))
    assert 0 <= delay <= 16


def test_invalid_retry_policy_rejected() -> None:
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=0)
