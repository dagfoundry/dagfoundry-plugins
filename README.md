# DagFoundry Plugins

Reusable Apache Airflow components: exchange timetables, a Docker operator for [DagFoundry Container](https://github.com/dagfoundry/dagfoundry-container) operations, and run tracking.

**Status: before the first release.** The package works from a source checkout with Airflow 3, and nothing is on PyPI yet. The API can change until 1.0. The [design document](docs/dagfoundry-plugins.md) describes later components.

## Install

Install it in the environment that runs Airflow. The `docker` extra is needed only for `DagFoundryDockerOperator`.

```sh
pip install "dagfoundry-plugins[docker] @ git+https://github.com/dagfoundry/dagfoundry-plugins"
```

Airflow discovers the timetables and the tracking listener through the package's plugin entry point.

## Components

| Component | Import from | Purpose |
| --- | --- | --- |
| `NYSETimetable` | `dagfoundry_plugins.timetables.nyse` | One run per New York Stock Exchange trading day |
| `NSETimetable` | `dagfoundry_plugins.timetables.nse` | One run per National Stock Exchange of India trading day |
| `DagFoundryDockerOperator` | `dagfoundry_plugins.operators.docker` | Run one container operation and return its validated outputs through XCom |
| `tracked_dag`, `attach_run_tracking` | `dagfoundry_plugins.tracking` | Record the runs and task attempts of one DAG |

## A customer ingestion DAG

This DAG needs Docker and the `dagfoundry-container:dev` image, built from the [container project](https://github.com/dagfoundry/dagfoundry-container). It reads sample data that is built into the image.

```python
import pendulum
from airflow.sdk import DAG
from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator
from dagfoundry_plugins.timetables.nyse import NYSETimetable

RUNTIME = {
    "image": "dagfoundry-container:dev",
    "environment": "pilot",
    "release": "rel-001",
    "mounts": [{"Type": "volume", "Source": "dagfoundry-data", "Target": "/data"}],
}

with DAG(
    dag_id="customer_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/New_York"),
    catchup=False,
    schedule=NYSETimetable(delay_minutes=15),
):
    extract = DagFoundryDockerOperator(
        task_id="extract",
        runtime=RUNTIME,
        operation="database.extract@1",
        arguments={"table": "customers"},
        bindings={"source": "customers_read"},
    )
    DagFoundryDockerOperator(
        task_id="validate",
        runtime=RUNTIME,
        operation="quality.validate@1",
        inputs={"records": extract.output["records"]},
        arguments={"checks": [{"kind": "not_null", "column": "customer_id"}]},
    )
```

## Timetables

Each run covers one trading day, from local midnight to the next midnight. With `delay_minutes=15`, Friday's data is due at 00:15 on Saturday. Weekends and exchange holidays have no run.

Both timetables accept `timezone`, `delay_minutes`, `extra_holidays` and `extra_working_days`. For example, `NYSETimetable(extra_holidays=["2026-07-13"])` skips that Monday.

## Run tracking

Set one of these variables on the Airflow services, and the listener records every DAG run and task attempt. The container settings take precedence.

| Variable | Records go to |
| --- | --- |
| `DAGFOUNDRY_TRACKING_DB_URL` | A database, through SQLAlchemy |
| `DAGFOUNDRY_TRACKING_IMAGE` or `DAGFOUNDRY_TRACKING_RUNTIME_JSON` | The `tracking.record@1` container operation |

To track only some DAGs, leave these unset. Use `@tracked_dag(store=...)` in place of `@dag`, or call `attach_run_tracking(dag, store=...)`, with a store such as `SqlRunStateStore(url)`.

## Related projects

[DagFoundry](https://github.com/dagfoundry/dagfoundry) checks YAML pipelines and builds DAGs that use these classes. [DagFoundry Container](https://github.com/dagfoundry/dagfoundry-container) provides the operations.

## License

[Apache License 2.0](LICENSE).
