"""Shared base class for stock-exchange Airflow timetables."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable

from dagfoundry_plugins.calendars.base import HolidayCalendar

FORMAT_VERSION = 1


def _parse_dates(values: Iterable[date | str]) -> tuple[date, ...]:
    parsed: list[date] = []
    for item in values:
        if isinstance(item, date) and not isinstance(item, datetime):
            parsed.append(item)
        elif isinstance(item, str):
            parsed.append(date.fromisoformat(item))
        else:
            raise TypeError(f"Expected date or ISO date string, got {type(item).__name__}.")
    return tuple(sorted(set(parsed)))


class ExchangeTimetable(Timetable):  # type: ignore[misc]
    """Airflow Timetable that schedules one interval per exchange business day."""

    def __init__(
        self,
        *,
        calendar: HolidayCalendar,
        timezone: str,
        delay_minutes: int = 0,
        extra_holidays: Iterable[date | str] = (),
        extra_working_days: Iterable[date | str] = (),
    ) -> None:
        if delay_minutes < 0:
            raise ValueError(f"delay_minutes must be >= 0, got {delay_minutes}.")
        # Validate timezone eagerly so invalid IANA names fail at DAG parse time.
        self._tz = ZoneInfo(timezone)
        self.timezone = timezone
        self.delay_minutes = delay_minutes
        self.extra_holidays = _parse_dates(extra_holidays)
        self.extra_working_days = _parse_dates(extra_working_days)
        self.calendar = calendar

    @property
    def summary(self) -> str:
        delay = f" +{self.delay_minutes}m" if self.delay_minutes else ""
        return f"{self.calendar.name} business days ({self.timezone}{delay})"

    def _interval_for_day(self, day: date) -> tuple[DataInterval, datetime]:
        next_day = day + timedelta(days=1)
        start = datetime(day.year, day.month, day.day, tzinfo=self._tz)
        end = datetime(next_day.year, next_day.month, next_day.day, tzinfo=self._tz)
        run_after = end + timedelta(minutes=self.delay_minutes)
        return DataInterval(start=start, end=end), run_after

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        if last_automated_data_interval is not None:
            last_day = last_automated_data_interval.start.astimezone(self._tz).date()
            candidate = self.calendar.next_business_day(last_day, inclusive=False)
        else:
            earliest = restriction.earliest
            if earliest is None:
                return None
            earliest_local = earliest.astimezone(self._tz)
            earliest_day = earliest_local.date()
            midnight = datetime(
                earliest_day.year, earliest_day.month, earliest_day.day, tzinfo=self._tz
            )
            if earliest_local > midnight:
                earliest_day += timedelta(days=1)
            candidate = self.calendar.next_business_day(earliest_day, inclusive=True)

            if not restriction.catchup:
                now = datetime.now(self._tz)
                latest_eligible = self._latest_eligible_day(now)
                candidate = max(candidate, latest_eligible)

        interval, run_after = self._interval_for_day(candidate)
        if restriction.latest is not None and interval.start > restriction.latest:
            return None
        return DagRunInfo(run_after=run_after, data_interval=interval)

    def infer_manual_data_interval(self, *, run_after: datetime) -> DataInterval:
        run_after_local = run_after.astimezone(self._tz)
        day = self._latest_eligible_day(run_after_local)
        interval, _ = self._interval_for_day(day)
        return interval

    def _latest_eligible_day(self, reference: datetime) -> date:
        """Return the most recent business day whose `end + delay_minutes <= reference`."""
        candidate = self.calendar.previous_business_day(reference.date(), inclusive=True)
        while True:
            _, run_after = self._interval_for_day(candidate)
            if run_after <= reference:
                return candidate
            candidate = self.calendar.previous_business_day(candidate, inclusive=False)

    def serialize(self) -> dict[str, Any]:
        return {
            "version": FORMAT_VERSION,
            "exchange": self.calendar.name,
            "timezone": self.timezone,
            "delay_minutes": self.delay_minutes,
            "extra_holidays": [day.isoformat() for day in self.extra_holidays],
            "extra_working_days": [day.isoformat() for day in self.extra_working_days],
        }

    @staticmethod
    def _validate_serialized(data: Mapping[str, Any], expected_exchange: str) -> dict[str, Any]:
        version = data.get("version")
        if version != FORMAT_VERSION:
            raise ValueError(f"Unsupported timetable format version: {version!r}.")
        exchange = data.get("exchange")
        if exchange != expected_exchange:
            raise ValueError(f'Expected exchange "{expected_exchange}", found "{exchange}".')
        return {
            "timezone": str(data["timezone"]),
            "delay_minutes": int(data.get("delay_minutes", 0)),
            "extra_holidays": list(data.get("extra_holidays", ())),
            "extra_working_days": list(data.get("extra_working_days", ())),
        }
