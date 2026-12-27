"""Core HolidayCalendar abstraction and business-day calculation functions."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, timedelta

from dagfoundry_plugins.calendars.observance import (
    STANDARD_WEEKEND,
    ObservanceRule,
    apply_observance,
    is_weekend,
)


@dataclass(frozen=True)
class HolidayRule:
    """Declarative rule that produces a holiday date for a given year."""

    name: str
    month: int | None = None
    day: int | None = None
    observance: ObservanceRule = ObservanceRule.NONE
    compute: Callable[[int], date | None] | None = None
    start_year: int | None = None
    end_year: int | None = None

    def date_for_year(self, year: int) -> date | None:
        """Return the observed holiday date in `year`, or None if not active in `year`."""
        if self.start_year is not None and year < self.start_year:
            return None
        if self.end_year is not None and year > self.end_year:
            return None
        if self.compute is not None:
            computed = self.compute(year)
            return None if computed is None else apply_observance(computed, self.observance)
        if self.month is None or self.day is None:
            raise ValueError(f'HolidayRule "{self.name}" needs either (month, day) or compute.')
        return apply_observance(date(year, self.month, self.day), self.observance)


class HolidayCalendar(ABC):
    """Base class for stock-exchange and regional business-day calendars."""

    name: str
    timezone: str
    weekend_days: frozenset[int] = STANDARD_WEEKEND

    def __init__(
        self,
        *,
        extra_holidays: Iterable[date] = (),
        extra_working_days: Iterable[date] = (),
    ) -> None:
        self.extra_holidays: frozenset[date] = frozenset(extra_holidays)
        self.extra_working_days: frozenset[date] = frozenset(extra_working_days)
        self._year_cache: dict[int, dict[date, str]] = {}

    @abstractmethod
    def _base_holidays_for_year(self, year: int) -> dict[date, str]:
        """Return `{date: holiday_name}` for `year` before applying custom overrides."""

    def named_holidays_for_year(self, year: int) -> dict[date, str]:
        """Return `{date: holiday_name}` for `year`, including overrides."""
        if year not in self._year_cache:
            holidays = dict(self._base_holidays_for_year(year))
            for day in self.extra_holidays:
                if day.year == year:
                    holidays.setdefault(day, "Extra Holiday")
            for day in self.extra_working_days:
                if day.year == year:
                    holidays.pop(day, None)
            self._year_cache[year] = holidays
        return dict(self._year_cache[year])

    def holidays_for_year(self, year: int) -> frozenset[date]:
        """Return the set of holiday dates in `year`."""
        return frozenset(self.named_holidays_for_year(year))

    def is_holiday(self, day: date) -> bool:
        """Return True if `day` is a scheduled holiday on this calendar."""
        return day in self.named_holidays_for_year(day.year)

    def holiday_name(self, day: date) -> str | None:
        """Return the holiday name for `day`, or None if `day` is not a holiday."""
        return self.named_holidays_for_year(day.year).get(day)

    def is_business_day(self, day: date) -> bool:
        """Return True when the exchange is open for regular trading on `day`."""
        if day in self.extra_working_days:
            return True
        if is_weekend(day, self.weekend_days):
            return False
        return not self.is_holiday(day)

    def next_business_day(self, day: date, *, inclusive: bool = False) -> date:
        """Return the next business day after (or on, if `inclusive`) `day`."""
        current = day if inclusive else day + timedelta(days=1)
        while not self.is_business_day(current):
            current += timedelta(days=1)
        return current

    def previous_business_day(self, day: date, *, inclusive: bool = False) -> date:
        """Return the previous business day before (or on, if `inclusive`) `day`."""
        current = day if inclusive else day - timedelta(days=1)
        while not self.is_business_day(current):
            current -= timedelta(days=1)
        return current

    def add_business_days(self, day: date, offset: int) -> date:
        """Advance (or rewind when `offset < 0`) by `offset` business days."""
        if offset == 0:
            return day
        step = 1 if offset > 0 else -1
        remaining = abs(offset)
        current = day
        while remaining > 0:
            current += timedelta(days=step)
            if self.is_business_day(current):
                remaining -= 1
        return current

    def business_days_between(
        self, start: date, end: date, *, inclusive: bool = True
    ) -> list[date]:
        """Return all business days from `start` to `end` in ascending order."""
        if end < start:
            return []
        current = start
        stop = end if inclusive else end - timedelta(days=1)
        days: list[date] = []
        while current <= stop:
            if self.is_business_day(current):
                days.append(current)
            current += timedelta(days=1)
        return days

    def business_day_count(self, start: date, end: date, *, inclusive: bool = True) -> int:
        """Return the number of business days between `start` and `end`."""
        return len(self.business_days_between(start, end, inclusive=inclusive))


def is_business_day(day: date, calendar: HolidayCalendar) -> bool:
    """Return True when `day` is a business day on `calendar`."""
    return calendar.is_business_day(day)


def next_business_day(day: date, calendar: HolidayCalendar, *, inclusive: bool = False) -> date:
    """Return the next business day on `calendar`."""
    return calendar.next_business_day(day, inclusive=inclusive)


def previous_business_day(day: date, calendar: HolidayCalendar, *, inclusive: bool = False) -> date:
    """Return the previous business day on `calendar`."""
    return calendar.previous_business_day(day, inclusive=inclusive)


def add_business_days(day: date, offset: int, calendar: HolidayCalendar) -> date:
    """Shift `day` by `offset` business days on `calendar`."""
    return calendar.add_business_days(day, offset)


def business_days_between(
    start: date, end: date, calendar: HolidayCalendar, *, inclusive: bool = True
) -> list[date]:
    """Return all business days between `start` and `end` on `calendar`."""
    return calendar.business_days_between(start, end, inclusive=inclusive)
