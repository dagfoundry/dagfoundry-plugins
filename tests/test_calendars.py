"""Tests for observance rules, HolidayCalendar helpers, NYSECalendar, and NSECalendar."""

from __future__ import annotations

from datetime import date

import pytest

from dagfoundry_plugins.calendars import (
    MONDAY,
    THURSDAY,
    NSECalendar,
    NYSECalendar,
    ObservanceRule,
    add_business_days,
    apply_observance,
    business_days_between,
    easter_sunday,
    good_friday,
    is_business_day,
    is_weekend,
    last_weekday_of_month,
    next_business_day,
    nth_weekday_of_month,
    previous_business_day,
)


@pytest.mark.parametrize(
    ("day", "rule", "expected"),
    [
        (date(2026, 7, 4), ObservanceRule.NONE, date(2026, 7, 4)),  # Saturday
        (date(2026, 7, 4), ObservanceRule.NEAREST_WORKDAY, date(2026, 7, 3)),  # Sat -> Fri
        (date(2027, 7, 4), ObservanceRule.NEAREST_WORKDAY, date(2027, 7, 5)),  # Sun -> Mon
        (date(2026, 7, 4), ObservanceRule.NEXT_MONDAY, date(2026, 7, 6)),  # Sat -> Mon
        (date(2022, 1, 1), ObservanceRule.NEXT_MONDAY_IF_SUNDAY, date(2022, 1, 1)),  # Sat stays
        (date(2023, 1, 1), ObservanceRule.NEXT_MONDAY_IF_SUNDAY, date(2023, 1, 2)),  # Sun -> Mon
        (date(2027, 7, 4), ObservanceRule.PREVIOUS_FRIDAY, date(2027, 7, 2)),  # Sun -> Fri
    ],
)
def test_apply_observance(day: date, rule: ObservanceRule, expected: date) -> None:
    assert apply_observance(day, rule) == expected


def test_date_helpers() -> None:
    assert is_weekend(date(2026, 7, 4)) is True
    assert is_weekend(date(2026, 7, 6)) is False
    assert nth_weekday_of_month(2026, 1, MONDAY, 3) == date(2026, 1, 19)  # MLK Day 2026
    assert nth_weekday_of_month(2026, 11, THURSDAY, 4) == date(2026, 11, 26)  # Thanksgiving 2026
    assert last_weekday_of_month(2026, 5, MONDAY) == date(2026, 5, 25)  # Memorial Day 2026
    assert easter_sunday(2025) == date(2025, 4, 20)
    assert good_friday(2025) == date(2025, 4, 18)
    assert easter_sunday(2026) == date(2026, 4, 5)
    assert good_friday(2026) == date(2026, 4, 3)


def test_nyse_calendar_2026_holidays() -> None:
    nyse = NYSECalendar()
    holidays_2026 = nyse.holidays_for_year(2026)
    expected = {
        date(2026, 1, 1),  # New Year's Day
        date(2026, 1, 19),  # MLK Day
        date(2026, 2, 16),  # Washington's Birthday
        date(2026, 4, 3),  # Good Friday
        date(2026, 5, 25),  # Memorial Day
        date(2026, 6, 19),  # Juneteenth
        date(2026, 7, 3),  # Independence Day (observed Fri for Sat Jul 4)
        date(2026, 9, 7),  # Labor Day
        date(2026, 11, 26),  # Thanksgiving
        date(2026, 12, 25),  # Christmas
    }
    assert holidays_2026 == expected
    assert nyse.is_business_day(date(2026, 7, 3)) is False
    assert nyse.is_business_day(date(2026, 7, 2)) is True
    assert nyse.is_business_day(date(2026, 7, 6)) is True


def test_nyse_rule_7_2_saturday_new_years_and_special_closure() -> None:
    nyse = NYSECalendar()
    # Jan 1, 2022 was Saturday; NYSE remained open on Friday Dec 31, 2021.
    assert nyse.is_business_day(date(2021, 12, 31)) is True
    assert nyse.is_business_day(date(2022, 1, 3)) is True
    # Jan 1, 2023 was Sunday; observed Monday Jan 2, 2023.
    assert nyse.is_business_day(date(2023, 1, 2)) is False
    # Special closure for Jimmy Carter on Jan 9, 2025.
    assert nyse.is_business_day(date(2025, 1, 9)) is False
    assert NYSECalendar(include_special_closures=False).is_business_day(date(2025, 1, 9)) is True


def test_nse_calendar_holidays_and_overrides() -> None:
    nse = NSECalendar()
    assert nse.timezone == "Asia/Kolkata"
    assert nse.is_business_day(date(2026, 1, 26)) is False  # Republic Day
    assert nse.is_business_day(date(2026, 3, 3)) is False  # Holi 2026
    assert nse.is_business_day(date(2026, 4, 3)) is False  # Good Friday 2026
    assert nse.is_business_day(date(2026, 4, 14)) is False  # Ambedkar Jayanti
    assert nse.is_business_day(date(2026, 5, 1)) is False  # Maharashtra Day
    assert nse.is_business_day(date(2026, 10, 2)) is False  # Gandhi Jayanti
    assert nse.is_business_day(date(2026, 10, 20)) is False  # Dussehra 2026
    assert nse.is_business_day(date(2026, 10, 21)) is True

    # Special trading session override (e.g., Saturday Budget session) and extra holiday.
    custom = NSECalendar(
        extra_holidays=[date(2026, 7, 13)],
        extra_working_days=[date(2026, 2, 1)],  # Sunday
    )
    assert custom.is_business_day(date(2026, 7, 13)) is False
    assert custom.is_business_day(date(2026, 2, 1)) is True


def test_business_day_navigation_functions() -> None:
    nyse = NYSECalendar()
    # Thu Jul 2, 2026 -> Fri Jul 3 is observed Independence Day, Sat/Sun weekend -> Mon Jul 6.
    assert is_business_day(date(2026, 7, 2), nyse) is True
    assert next_business_day(date(2026, 7, 2), nyse) == date(2026, 7, 6)
    assert next_business_day(date(2026, 7, 2), nyse, inclusive=True) == date(2026, 7, 2)
    assert previous_business_day(date(2026, 7, 6), nyse) == date(2026, 7, 2)
    assert add_business_days(date(2026, 7, 2), 2, nyse) == date(2026, 7, 7)
    assert add_business_days(date(2026, 7, 7), -2, nyse) == date(2026, 7, 2)
    assert add_business_days(date(2026, 7, 2), 0, nyse) == date(2026, 7, 2)
    assert business_days_between(date(2026, 7, 1), date(2026, 7, 7), nyse) == [
        date(2026, 7, 1),
        date(2026, 7, 2),
        date(2026, 7, 6),
        date(2026, 7, 7),
    ]
    assert nyse.business_day_count(date(2026, 7, 1), date(2026, 7, 7)) == 4
