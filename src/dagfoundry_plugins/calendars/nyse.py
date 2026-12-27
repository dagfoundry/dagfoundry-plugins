"""New York Stock Exchange (NYSE) holiday calendar."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date

from dagfoundry_plugins.calendars.base import HolidayCalendar, HolidayRule
from dagfoundry_plugins.calendars.observance import (
    MONDAY,
    THURSDAY,
    ObservanceRule,
    good_friday,
    last_weekday_of_month,
    nth_weekday_of_month,
)

NYSE_RULES: tuple[HolidayRule, ...] = (
    # Per NYSE Rule 7.2, when Jan 1 falls on Saturday, Friday Dec 31 is not observed as a holiday.
    HolidayRule(
        name="New Year's Day",
        month=1,
        day=1,
        observance=ObservanceRule.NEXT_MONDAY_IF_SUNDAY,
    ),
    HolidayRule(
        name="Martin Luther King Jr. Day",
        compute=lambda year: nth_weekday_of_month(year, 1, MONDAY, 3),
        start_year=1998,
    ),
    HolidayRule(
        name="Washington's Birthday",
        compute=lambda year: nth_weekday_of_month(year, 2, MONDAY, 3),
    ),
    HolidayRule(
        name="Good Friday",
        compute=good_friday,
    ),
    HolidayRule(
        name="Memorial Day",
        compute=lambda year: last_weekday_of_month(year, 5, MONDAY),
    ),
    HolidayRule(
        name="Juneteenth National Independence Day",
        month=6,
        day=19,
        observance=ObservanceRule.NEAREST_WORKDAY,
        start_year=2022,
    ),
    HolidayRule(
        name="Independence Day",
        month=7,
        day=4,
        observance=ObservanceRule.NEAREST_WORKDAY,
    ),
    HolidayRule(
        name="Labor Day",
        compute=lambda year: nth_weekday_of_month(year, 9, MONDAY, 1),
    ),
    HolidayRule(
        name="Thanksgiving Day",
        compute=lambda year: nth_weekday_of_month(year, 11, THURSDAY, 4),
    ),
    HolidayRule(
        name="Christmas Day",
        month=12,
        day=25,
        observance=ObservanceRule.NEAREST_WORKDAY,
    ),
)

# Historical one-off full-day market closures.
NYSE_SPECIAL_CLOSURES: dict[date, str] = {
    date(2018, 12, 5): "National Day of Mourning (George H.W. Bush)",
    date(2025, 1, 9): "National Day of Mourning (Jimmy Carter)",
}


class NYSECalendar(HolidayCalendar):
    """Holiday calendar for the New York Stock Exchange (NYSE)."""

    name = "NYSE"
    timezone = "America/New_York"

    def __init__(
        self,
        *,
        extra_holidays: Iterable[date] = (),
        extra_working_days: Iterable[date] = (),
        include_special_closures: bool = True,
    ) -> None:
        super().__init__(
            extra_holidays=extra_holidays,
            extra_working_days=extra_working_days,
        )
        self.include_special_closures = include_special_closures

    def _base_holidays_for_year(self, year: int) -> dict[date, str]:
        holidays: dict[date, str] = {}
        for rule in NYSE_RULES:
            observed = rule.date_for_year(year)
            if observed is not None:
                holidays[observed] = rule.name
        if self.include_special_closures:
            for closed_day, label in NYSE_SPECIAL_CLOSURES.items():
                if closed_day.year == year:
                    holidays[closed_day] = label
        return holidays
