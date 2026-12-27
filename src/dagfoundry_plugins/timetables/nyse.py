"""Airflow Timetable for New York Stock Exchange (NYSE) trading days."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

from dagfoundry_plugins.calendars.nyse import NYSECalendar
from dagfoundry_plugins.timetables.exchange import ExchangeTimetable, _parse_dates


class NYSETimetable(ExchangeTimetable):
    """Schedule one data interval per NYSE trading day."""

    def __init__(
        self,
        *,
        timezone: str = NYSECalendar.timezone,
        delay_minutes: int = 0,
        extra_holidays: Iterable[date | str] = (),
        extra_working_days: Iterable[date | str] = (),
        include_special_closures: bool = True,
    ) -> None:
        parsed_holidays = _parse_dates(extra_holidays)
        parsed_working = _parse_dates(extra_working_days)
        calendar = NYSECalendar(
            extra_holidays=parsed_holidays,
            extra_working_days=parsed_working,
            include_special_closures=include_special_closures,
        )
        self.include_special_closures = include_special_closures
        super().__init__(
            calendar=calendar,
            timezone=timezone,
            delay_minutes=delay_minutes,
            extra_holidays=parsed_holidays,
            extra_working_days=parsed_working,
        )

    def serialize(self) -> dict[str, Any]:
        payload = super().serialize()
        payload["include_special_closures"] = self.include_special_closures
        return payload

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> NYSETimetable:
        common = cls._validate_serialized(data, NYSECalendar.name)
        return cls(
            **common,
            include_special_closures=bool(data.get("include_special_closures", True)),
        )
