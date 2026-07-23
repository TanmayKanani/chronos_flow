from datetime import datetime, timezone

import pytest

from chronosflow.cron import CronExpression
from chronosflow.exceptions import InvalidCronExpression


def test_cron_supports_steps_ranges_and_lists() -> None:
    cron = CronExpression("*/15 9-10 * * 1-5")
    assert cron.matches(datetime(2026, 7, 23, 9, 30, tzinfo=timezone.utc))
    assert not cron.matches(datetime(2026, 7, 25, 9, 30, tzinfo=timezone.utc))


def test_next_after_finds_next_minute_boundary() -> None:
    cron = CronExpression("0 10 * * *")
    current = datetime(2026, 7, 23, 10, 0, 59, tzinfo=timezone.utc)
    assert cron.next_after(current) == datetime(2026, 7, 24, 10, 0, tzinfo=timezone.utc)


def test_invalid_expression_rejected() -> None:
    with pytest.raises(InvalidCronExpression):
        CronExpression("61 * * * *")


def test_day_of_month_and_weekday_follow_standard_or_semantics() -> None:
    cron = CronExpression("0 0 13 * 5")
    # Friday that is not the 13th.
    assert cron.matches(datetime(2026, 7, 24, 0, 0, tzinfo=timezone.utc))
    # The 13th that is not Friday.
    assert cron.matches(datetime(2026, 8, 13, 0, 0, tzinfo=timezone.utc))
    assert not cron.matches(datetime(2026, 8, 12, 0, 0, tzinfo=timezone.utc))
