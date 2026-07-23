from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .exceptions import InvalidCronExpression


@dataclass(frozen=True)
class _Field:
    values: frozenset[int]
    unrestricted: bool = False

    def matches(self, value: int) -> bool:
        return value in self.values


def _parse_field(text: str, minimum: int, maximum: int, *, sunday_alias: bool = False) -> _Field:
    values: set[int] = set()
    for component in text.split(","):
        component = component.strip()
        if not component:
            raise InvalidCronExpression("empty cron component")
        base, slash, step_text = component.partition("/")
        step = int(step_text) if slash else 1
        if step <= 0:
            raise InvalidCronExpression("cron step must be positive")
        if base == "*":
            start, end = minimum, maximum
        elif "-" in base:
            left, right = base.split("-", 1)
            start, end = int(left), int(right)
        else:
            start = end = int(base)
        if start < minimum or end > maximum or start > end:
            raise InvalidCronExpression(f"value out of range: {component}")
        values.update(range(start, end + 1, step))
    if sunday_alias and 7 in values:
        values.remove(7)
        values.add(0)
    return _Field(frozenset(values), unrestricted=text == "*")


class CronExpression:
    """Small dependency-free five-field cron parser.

    Supports wildcards, lists, ranges, and steps. Fields are minute, hour,
    day-of-month, month, and day-of-week (0 or 7 = Sunday).
    """

    def __init__(self, expression: str) -> None:
        parts = expression.split()
        if len(parts) != 5:
            raise InvalidCronExpression("cron expression must contain five fields")
        try:
            self.minute = _parse_field(parts[0], 0, 59)
            self.hour = _parse_field(parts[1], 0, 23)
            self.day = _parse_field(parts[2], 1, 31)
            self.month = _parse_field(parts[3], 1, 12)
            self.weekday = _parse_field(parts[4], 0, 7, sunday_alias=True)
        except ValueError as exc:
            raise InvalidCronExpression(str(exc)) from exc
        self.expression = expression

    def matches(self, value: datetime) -> bool:
        value = value.astimezone(timezone.utc)
        cron_weekday = (value.weekday() + 1) % 7
        day_matches = self.day.matches(value.day)
        weekday_matches = self.weekday.matches(cron_weekday)
        if self.day.unrestricted:
            calendar_day_matches = weekday_matches
        elif self.weekday.unrestricted:
            calendar_day_matches = day_matches
        else:
            # Traditional five-field cron uses OR when both fields are restricted.
            calendar_day_matches = day_matches or weekday_matches
        return (
            self.minute.matches(value.minute)
            and self.hour.matches(value.hour)
            and self.month.matches(value.month)
            and calendar_day_matches
        )

    def next_after(self, value: datetime) -> datetime:
        candidate = (
            value.astimezone(timezone.utc).replace(second=0, microsecond=0)
            + timedelta(minutes=1)
        )
        limit = candidate + timedelta(days=366 * 5)
        while candidate <= limit:
            if self.matches(candidate):
                return candidate
            candidate += timedelta(minutes=1)
        raise InvalidCronExpression("no matching time found within five years")
