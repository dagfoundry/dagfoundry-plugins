# DagFoundry Plugins

A proposed Python package of reusable Apache Airflow components. Teams can share an operator and timetable while choosing their own data sources, calendars and runtime settings.

**Status — design stage.** The [project plan](docs/dagfoundry-plugins.md) describes the proposed API and rollout. There is no installable package yet.

## First components

| Component | Purpose | Planned package |
| --- | --- | --- |
| `BusinessDayTimetable` | Schedule one interval per business day using a versioned calendar, time zone and delay. | `dagfoundry-plugins` |
| `DagFoundryDockerOperator` | Run a registered ETL operation in Docker and return validated output references through XCom. | `dagfoundry-plugins[docker]` |

A team using only the timetable would need no Docker provider. Both components are designed for hand-written Airflow DAGs. The DagFoundry compiler would later generate DAGs using the same classes.

## A customer ingestion DAG

This example illustrates the proposed API. The deployment supplies `customer_runtime`, a reference to approved settings for the image, connections and shared storage.

```python
import pendulum
from airflow.sdk import DAG
from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator
from dagfoundry_plugins.timetables.business_day import BusinessDayTimetable

with DAG(
    dag_id="customer_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    schedule=BusinessDayTimetable(
        calendar="weekdays.r1", timezone="UTC", delay_minutes=15
    ),
):
    extract = DagFoundryDockerOperator(
        task_id="extract",
        runtime=customer_runtime,
        operation="database.extract@1",
        arguments={"table": "customers"},
    )
```

The timetable covers each business day from midnight to the next midnight. With a 15-minute delay, Friday's data becomes eligible for processing at 00:15 UTC on Saturday.

### Two teams, one timetable

Suppose Orders marks Monday, 13 July 2026 as a holiday. Customers keeps its existing calendar. The [schedule comparison](docs/dagfoundry-plugins.md#a-schedule-change-reviewers-can-verify) shows what a reviewer should expect for Monday's data.

| Team | Calendar change | Run on Tuesday, 14 July at 00:15 UTC |
| --- | --- | --- |
| Customers | Keep `weekdays.r1` | Scheduled as before |
| Orders | Switch from `orders.r1` to `orders.r2` | No run scheduled |

## Sharing a component

DAG authors would import operators directly. Airflow would discover the timetable through the package's [plugin entry point](docs/dagfoundry-plugins.md#packaging-and-airflow-discovery).

Each shared component needs a named owner, a versioned contract, example consumers and regression tests. Platform maintainers review compatibility and publish the wheel and extension catalog. The [contribution and upgrade plan](docs/dagfoundry-plugins.md#how-teams-contribute-and-adopt-changes) covers team visibility, migrations and retirement.

[Later candidates](docs/dagfoundry-plugins.md#what-teams-can-reuse) include sensors, triggers, hooks, notifiers, macros and operator links. The [first integration tests](docs/dagfoundry-plugins.md#rollout) target Airflow 3.4.1 on Linux with Python 3.13.

## Related projects

[DagFoundry Container](../dagfoundry-container/README.md) owns the ETL handlers and execution protocol. [DagFoundry](../dagfoundry/README.md) owns pipeline validation and DAG generation. These links assume all three project folders share a parent directory.
