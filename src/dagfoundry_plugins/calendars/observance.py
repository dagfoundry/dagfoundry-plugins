"""Holiday observance rules and date-calculation utilities."""

from __future__ import annotations

from datetime import date, timedelta
from enum import StrEnum

MONDAY = 0
TUESDAY = 1
WEDNESDAY = 2
THURSDAY = 3
FRIDAY = 4
SATURDAY = 5
SUNDAY = 6

STANDARD_WEEKEND: frozenset[int] = frozenset({SATURDAY, SUNDAY})


class ObservanceRule(StrEnum):
    """How a fixed-date holiday shifts when it falls on a weekend."""

    NONE = "none"
    NEAREST_WORKDAY = "nearest_workday"
    NEXT_MONDAY = "next_monday"
    NEXT_MONDAY_IF_SUNDAY = "next_monday_if_sunday"
    PREVIOUS_FRIDAY = "previous_friday"


def is_weekend(day: date, weekend_days: frozenset[int] = STANDARD_WEEKEND) -> bool:
    """Return True when `day` falls on one of `weekend_days` (Monday=0 .. Sunday=6)."""
    return day.weekday() in weekend_days


def apply_observance(day: date, rule: ObservanceRule) -> date:
    """Return the observed date for `day` under `rule`."""
    weekday = day.weekday()
    if rule is ObservanceRule.NONE:
        return day
    if rule is ObservanceRule.NEAREST_WORKDAY:
        if weekday == SATURDAY:
            return day - timedelta(days=1)
        if weekday == SUNDAY:
            return day + timedelta(days=1)
        return day
    if rule is ObservanceRule.NEXT_MONDAY:
        if weekday == SATURDAY:
            return day + timedelta(days=2)
        if weekday == SUNDAY:
            return day + timedelta(days=1)
        return day
    if rule is ObservanceRule.NEXT_MONDAY_IF_SUNDAY:
        if weekday == SUNDAY:
            return day + timedelta(days=1)
        return day
    if rule is ObservanceRule.PREVIOUS_FRIDAY:
        if weekday == SATURDAY:
            return day - timedelta(days=1)
        if weekday == SUNDAY:
            return day - timedelta(days=2)
        return day
    return day


def nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> date:
    """Return the `n`-th occurrence (1-indexed) of `weekday` (0=Mon..6=Sun) in `year`/`month`."""
    if n < 1 or n > 5:
        raise ValueError(f"n must be between 1 and 5, got {n}.")
    if weekday < MONDAY or weekday > SUNDAY:
        raise ValueError(f"weekday must be between 0 and 6, got {weekday}.")
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    result = first + timedelta(days=offset + (n - 1) * 7)
    if result.month != month:
        raise ValueError(
            f"Month {year}-{month:02d} does not have occurrence {n} of weekday {weekday}."
        )
    return result


def last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """Return the last occurrence of `weekday` (0=Mon..6=Sun) in `year`/`month`."""
    if weekday < MONDAY or weekday > SUNDAY:
        raise ValueError(f"weekday must be between 0 and 6, got {weekday}.")
    next_month = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last_day = next_month - timedelta(days=1)
    offset = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=offset)


def easter_sunday(year: int) -> date:
    """Return Western (Gregorian) Easter Sunday for `year` using the Meeus/Jones/Butcher algorithm."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    el = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * el) // 451
    month = (h + el - 7 * m + 114) // 31
    day = ((h + el - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def good_friday(year: int) -> date:
    """Return Good Friday (two days before Western Easter Sunday) for `year`."""
    return easter_sunday(year) - timedelta(days=2)
