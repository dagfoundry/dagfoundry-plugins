"""Airflow plugin registration for shared DagFoundry timetables."""

from typing import ClassVar

from airflow.plugins_manager import AirflowPlugin

from dagfoundry_plugins.timetables.nse import NSETimetable
from dagfoundry_plugins.timetables.nyse import NYSETimetable
from dagfoundry_plugins.tracking.listener import PipelineRunListener


class DagFoundrySharedPlugin(AirflowPlugin):  # type: ignore[misc]
    """Registers exchange-specific timetables and pipeline run tracking listener with Airflow."""

    name = "dagfoundry_shared"
    timetables: ClassVar[list[type[object]]] = [NYSETimetable, NSETimetable]
    listeners: ClassVar[list[object]] = [PipelineRunListener()]
