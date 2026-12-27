"""Airflow Timetable for National Stock Exchange of India (NSE) trading days."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

from dagfoundry_plugins.calendars.nse import NSECalendar
from dagfoundry_plugins.timetables.exchange import ExchangeTimetable, _parse_dates


class NSETimetable(ExchangeTimetable):
    """Schedule one data interval per NSE trading day."""

    def __init__(
        self,
        *,
        timezone: str = NSECalendar.timezone,
        delay_minutes: int = 0,
        extra_holidays: Iterable[date | str] = (),
        extra_working_days: Iterable[date | str] = (),
    ) -> None:
        parsed_holidays = _parse_dates(extra_holidays)
        parsed_working = _parse_dates(extra_working_days)
        calendar = NSECalendar(
            extra_holidays=parsed_holidays,
            extra_working_days=parsed_working,
        )
        super().__init__(
            calendar=calendar,
            timezone=timezone,
            delay_minutes=delay_minutes,
            extra_holidays=parsed_holidays,
            extra_working_days=parsed_working,
        )

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> NSETimetable:
        common = cls._validate_serialized(data, NSECalendar.name)
        return cls(**common)
