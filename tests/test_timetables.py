"""Unit tests for NYSETimetable, NSETimetable, and DagFoundrySharedPlugin."""

from __future__ import annotations

import importlib
import sys
import types
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

import pytest


@dataclass(frozen=True)
class FakeDataInterval:
    start: datetime
    end: datetime


@dataclass(frozen=True)
class FakeDagRunInfo:
    run_after: datetime
    data_interval: FakeDataInterval


@dataclass(frozen=True)
class FakeTimeRestriction:
    earliest: datetime | None
    latest: datetime | None
    catchup: bool


class FakeTimetable:
    pass


class FakeAirflowPlugin:
    pass


def _install_fake_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    airflow_mod = types.ModuleType("airflow")
    timetables_pkg = types.ModuleType("airflow.timetables")
    base_mod = types.ModuleType("airflow.timetables.base")
    base_mod.DataInterval = FakeDataInterval  # type: ignore[attr-defined]
    base_mod.DagRunInfo = FakeDagRunInfo  # type: ignore[attr-defined]
    base_mod.TimeRestriction = FakeTimeRestriction  # type: ignore[attr-defined]
    base_mod.Timetable = FakeTimetable  # type: ignore[attr-defined]

    plugins_mod = types.ModuleType("airflow.plugins_manager")
    plugins_mod.AirflowPlugin = FakeAirflowPlugin  # type: ignore[attr-defined]

    for name, mod in (
        ("airflow", airflow_mod),
        ("airflow.timetables", timetables_pkg),
        ("airflow.timetables.base", base_mod),
        ("airflow.plugins_manager", plugins_mod),
    ):
        monkeypatch.setitem(sys.modules, name, mod)

    for cached in (
        "dagfoundry_plugins.timetables.exchange",
        "dagfoundry_plugins.timetables.nyse",
        "dagfoundry_plugins.timetables.nse",
        "dagfoundry_plugins.timetables",
        "dagfoundry_plugins.plugin",
    ):
        sys.modules.pop(cached, None)


def test_nyse_timetable_skips_weekends_holidays_and_respects_delay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_airflow(monkeypatch)
    nyse_mod = importlib.import_module("dagfoundry_plugins.timetables.nyse")
    tt: Any = nyse_mod.NYSETimetable(delay_minutes=15)

    tz = ZoneInfo("America/New_York")
    # Start on Thu Jul 2, 2026 (Fri Jul 3 is observed Independence Day).
    restriction = FakeTimeRestriction(
        earliest=datetime(2026, 7, 2, 0, 0, tzinfo=tz),
        latest=datetime(2026, 7, 7, 0, 0, tzinfo=tz),
        catchup=True,
    )
    first = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
    assert first.data_interval == FakeDataInterval(
        start=datetime(2026, 7, 2, 0, 0, tzinfo=tz),
        end=datetime(2026, 7, 3, 0, 0, tzinfo=tz),
    )
    assert first.run_after == datetime(2026, 7, 3, 0, 15, tzinfo=tz)

    # Next run skips Fri Jul 3 (holiday), Sat Jul 4, Sun Jul 5 -> Mon Jul 6.
    second = tt.next_dagrun_info(
        last_automated_data_interval=first.data_interval, restriction=restriction
    )
    assert second.data_interval == FakeDataInterval(
        start=datetime(2026, 7, 6, 0, 0, tzinfo=tz),
        end=datetime(2026, 7, 7, 0, 0, tzinfo=tz),
    )
    assert second.run_after == datetime(2026, 7, 7, 0, 15, tzinfo=tz)

    # Third run (Jul 7) is on latest boundary; fourth (Jul 8) exceeds latest -> None.
    third = tt.next_dagrun_info(
        last_automated_data_interval=second.data_interval, restriction=restriction
    )
    assert third.data_interval.start == datetime(2026, 7, 7, 0, 0, tzinfo=tz)
    fourth = tt.next_dagrun_info(
        last_automated_data_interval=third.data_interval, restriction=restriction
    )
    assert fourth is None


def test_nyse_timetable_manual_interval_and_serialization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_airflow(monkeypatch)
    nyse_mod = importlib.import_module("dagfoundry_plugins.timetables.nyse")
    tt: Any = nyse_mod.NYSETimetable(delay_minutes=15, extra_holidays=["2026-07-06"])

    tz = ZoneInfo("America/New_York")
    # Manual run on Tue Jul 7 at 01:00 ET: Jul 3 (holiday), Jul 4-5 (weekend), Jul 6 (extra holiday)
    # -> most recent completed trading day is Thu Jul 2.
    manual = tt.infer_manual_data_interval(run_after=datetime(2026, 7, 7, 1, 0, tzinfo=tz))
    assert manual == FakeDataInterval(
        start=datetime(2026, 7, 2, 0, 0, tzinfo=tz),
        end=datetime(2026, 7, 3, 0, 0, tzinfo=tz),
    )

    serialized = tt.serialize()
    restored = nyse_mod.NYSETimetable.deserialize(serialized)
    assert restored.serialize() == serialized
    assert restored.calendar.is_business_day(datetime(2026, 7, 6).date()) is False


def test_nse_timetable_skips_nse_holidays_and_serializes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_airflow(monkeypatch)
    nse_mod = importlib.import_module("dagfoundry_plugins.timetables.nse")
    tt: Any = nse_mod.NSETimetable(delay_minutes=30)

    tz = ZoneInfo("Asia/Kolkata")
    # Fri Jan 23, 2026 -> Sat/Sun weekend -> Mon Jan 26 (Republic Day) -> Tue Jan 27.
    restriction = FakeTimeRestriction(
        earliest=datetime(2026, 1, 23, 0, 0, tzinfo=tz),
        latest=None,
        catchup=True,
    )
    first = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
    assert first.data_interval == FakeDataInterval(
        start=datetime(2026, 1, 23, 0, 0, tzinfo=tz),
        end=datetime(2026, 1, 24, 0, 0, tzinfo=tz),
    )
    assert first.run_after == datetime(2026, 1, 24, 0, 30, tzinfo=tz)

    second = tt.next_dagrun_info(
        last_automated_data_interval=first.data_interval, restriction=restriction
    )
    assert second.data_interval == FakeDataInterval(
        start=datetime(2026, 1, 27, 0, 0, tzinfo=tz),
        end=datetime(2026, 1, 28, 0, 0, tzinfo=tz),
    )

    serialized = tt.serialize()
    restored = nse_mod.NSETimetable.deserialize(serialized)
    assert restored.serialize() == serialized
    assert restored.timezone == "Asia/Kolkata"


def test_airflow_plugin_registers_both_exchange_timetables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_airflow(monkeypatch)
    plugin_mod = importlib.import_module("dagfoundry_plugins.plugin")
    nyse_mod = importlib.import_module("dagfoundry_plugins.timetables.nyse")
    nse_mod = importlib.import_module("dagfoundry_plugins.timetables.nse")

    plugin_cls = plugin_mod.DagFoundrySharedPlugin
    assert plugin_cls.name == "dagfoundry_shared"
    assert plugin_cls.timetables == [nyse_mod.NYSETimetable, nse_mod.NSETimetable]
