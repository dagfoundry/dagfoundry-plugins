"""National Stock Exchange of India (NSE) holiday calendar."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date

from dagfoundry_plugins.calendars.base import HolidayCalendar, HolidayRule
from dagfoundry_plugins.calendars.observance import ObservanceRule, good_friday

# Fixed-date statutory & computed Gregorian holidays on NSE (NSE does not shift weekend holidays).
NSE_FIXED_RULES: tuple[HolidayRule, ...] = (
    HolidayRule(name="Republic Day", month=1, day=26, observance=ObservanceRule.NONE),
    HolidayRule(name="Good Friday", compute=good_friday),
    HolidayRule(
        name="Dr. Baba Saheb Ambedkar Jayanti",
        month=4,
        day=14,
        observance=ObservanceRule.NONE,
    ),
    HolidayRule(name="Maharashtra Day", month=5, day=1, observance=ObservanceRule.NONE),
    HolidayRule(name="Independence Day", month=8, day=15, observance=ObservanceRule.NONE),
    HolidayRule(name="Mahatma Gandhi Jayanti", month=10, day=2, observance=ObservanceRule.NONE),
    HolidayRule(name="Christmas", month=12, day=25, observance=ObservanceRule.NONE),
)

# Lunar / regional NSE equity segment trading holidays by year.
NSE_LUNAR_HOLIDAYS: dict[int, dict[date, str]] = {
    2025: {
        date(2025, 2, 26): "Mahashivratri",
        date(2025, 3, 14): "Holi",
        date(2025, 3, 31): "Id-Ul-Fitr (Ramzan Id)",
        date(2025, 4, 10): "Shri Mahavir Jayanti",
        date(2025, 8, 27): "Ganesh Chaturthi",
        date(2025, 10, 2): "Mahatma Gandhi Jayanti / Dussehra",
        date(2025, 10, 21): "Diwali Laxmi Pujan",
        date(2025, 10, 22): "Diwali Balipratipada",
        date(2025, 11, 5): "Prakash Gurpurb Sri Guru Nanak Dev",
    },
    2026: {
        date(2026, 3, 3): "Holi",
        date(2026, 3, 26): "Shri Ram Navami",
        date(2026, 3, 31): "Shri Mahavir Jayanti",
        date(2026, 5, 28): "Bakri Id",
        date(2026, 6, 26): "Muharram",
        date(2026, 9, 14): "Ganesh Chaturthi",
        date(2026, 10, 20): "Dussehra",
        date(2026, 11, 10): "Diwali Balipratipada",
        date(2026, 11, 24): "Prakash Gurpurb Sri Guru Nanak Dev",
    },
    2027: {
        date(2027, 3, 6): "Mahashivratri",
        date(2027, 3, 22): "Holi",
        date(2027, 4, 15): "Shri Ram Navami",
        date(2027, 4, 19): "Shri Mahavir Jayanti",
        date(2027, 5, 17): "Bakri Id",
        date(2027, 6, 16): "Muharram",
        date(2027, 9, 4): "Ganesh Chaturthi",
        date(2027, 10, 11): "Dussehra",
        date(2027, 10, 29): "Diwali Laxmi Pujan",
        date(2027, 11, 14): "Prakash Gurpurb Sri Guru Nanak Dev",
    },
}


class NSECalendar(HolidayCalendar):
    """Holiday calendar for the National Stock Exchange of India (NSE)."""

    name = "NSE"
    timezone = "Asia/Kolkata"

    def __init__(
        self,
        *,
        extra_holidays: Iterable[date] = (),
        extra_working_days: Iterable[date] = (),
        additional_year_holidays: Mapping[int, Mapping[date, str]] | None = None,
    ) -> None:
        super().__init__(
            extra_holidays=extra_holidays,
            extra_working_days=extra_working_days,
        )
        self._additional_year_holidays: dict[int, dict[date, str]] = {
            year: dict(entries) for year, entries in (additional_year_holidays or {}).items()
        }

    @property
    def supported_lunar_years(self) -> frozenset[int]:
        """Years that have explicit lunar/regional NSE holiday schedules loaded."""
        return frozenset(NSE_LUNAR_HOLIDAYS) | frozenset(self._additional_year_holidays)

    def _base_holidays_for_year(self, year: int) -> dict[date, str]:
        holidays: dict[date, str] = {}
        for rule in NSE_FIXED_RULES:
            observed = rule.date_for_year(year)
            if observed is not None:
                holidays[observed] = rule.name
        if year in NSE_LUNAR_HOLIDAYS:
            holidays.update(NSE_LUNAR_HOLIDAYS[year])
        if year in self._additional_year_holidays:
            holidays.update(self._additional_year_holidays[year])
        return holidays
