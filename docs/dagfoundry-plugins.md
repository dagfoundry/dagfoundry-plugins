# dagfoundry-plugins

[Project index](../../dagfoundry/README.md) · [Compiler architecture](../../dagfoundry/docs/architecture.md) · [Container plan](../../dagfoundry-container/docs/dagfoundry-container.md) · [Rollout](#rollout)

**Design proposal, partly built.** Give teams one independently versioned Python package of reusable Airflow components. The [README](../README.md) documents what works today. This page keeps the original design, so its examples do not all run.

| Part of the design | Status |
| --- | --- |
| `DagFoundryDockerOperator` | Built |
| `BusinessDayTimetable` with versioned calendars such as `orders.r2` | Not built. `NYSETimetable` and `NSETimetable` were built instead, with `extra_holidays` and `extra_working_days` |
| Listeners | Built, for run tracking |
| Compiler support | Built for the two exchange timetables and for container operations. The `platform.business_day@1` binding is not |
| Extension catalog, sensors, triggers, hooks, notifiers, macros and operator links | Not built |

**Pilot.** The Customers and Orders teams use the same Docker operator and business-day timetable. Each team supplies its own calendar and runtime configuration. When Orders adds a holiday, a reviewer should see which run disappears and confirm that the Customers schedule stays the same.

## Where code belongs

The GitHub repository is `dagfoundry/dagfoundry-plugins`, a sibling of the compiler and container projects. The [repository boundaries](../../dagfoundry/docs/architecture.md#repository-boundaries) define what each project releases.

| Project | Owns | Example |
| --- | --- | --- |
| `dagfoundry/dagfoundry` | Offline validation, change review, deployment locks and Airflow adapters | Translate `database.extract@1` into a task and attach its schedule. |
| `dagfoundry/dagfoundry-plugins` | Reusable Airflow classes, their registration and compatibility tests | Compute the next interval and launch a task with the approved image. |
| `dagfoundry/dagfoundry-container` | ETL handlers, connectors, data movement and write guarantees | Read a snapshot and publish the dataset manifest. |
| Team DAG project | Pipeline definitions, selected calendars, logical resources and team tests | Select the customer table, timetable and approved runtime. |

The shared package should work without the compiler. The offline compiler should work without the shared package or Airflow. The plugins project owns the Airflow extension catalog. Its Docker extra uses the versioned ETL protocol schemas and test fixtures released by the [container project](../../dagfoundry-container/docs/dagfoundry-container.md#adding-operations-and-connectors).

## What teams can reuse

| Component | First candidate | How teams use it |
| --- | --- | --- |
| Operators | `DagFoundryDockerOperator` | Run any registered container operation through the same request and result protocol. |
| Timetables | `BusinessDayTimetable` | Choose a calendar, time zone and delay after the data interval closes. |
| Sensors and triggers | `ManifestReadySensor` and `ManifestReadyTrigger` | Wait for an external producer to publish a complete manifest. Use normal dependencies for tasks in the same DAG. |
| Hooks | `ManifestHook` | Look up a manifest using an Airflow connection at execution time. Leave bulk reads to the container. |
| Notifiers and callbacks | `PipelineFailureNotifier` | Send a redacted failure summary through the team's configured destination. |
| Macros and operator links | `business_date` and a run details link | Format an interval for templates or link an operator to an authorized run page. |
| Listeners | Shared audit events | Enable only after platform review of cross-team event visibility, performance and failure handling. |

Start with the operator and timetable. Add another component when a second pipeline can demonstrate reuse or a platform requirement justifies it.

## A team's first DAG

This proposed Python example uses the same operator as the [three-task ingestion example](../../dagfoundry-container/docs/dagfoundry-container.md#first-pipeline). The deployment supplies `customer_runtime`, a serializable reference to approved configuration. The team can add validation and loading in the same way.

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

Orders uses `order_ingestion`, `orders_runtime`, table `orders` and its own calendar. Both DAGs import the same classes. The example team names and calendars are illustrative.

### A schedule change reviewers can verify

Each eligible date covers the half-open interval from local midnight to the following local midnight. Add the delay to the end to determine when the run becomes eligible. A weekend or holiday contributes no interval. Friday's data therefore becomes eligible on Saturday, even when Monday is a holiday.

For this UTC fixture, `weekdays.r1` and `orders.r1` exclude weekends. The proposed `orders.r2` also excludes Monday, 13 July 2026. Only Orders selects the new revision.

| Data date | Customers, unchanged | Orders before | Orders after |
| --- | --- | --- | --- |
| Fri 10 July | Sat 11 July 00:15 | Sat 11 July 00:15 | Sat 11 July 00:15 |
| Mon 13 July | Tue 14 July 00:15 | Tue 14 July 00:15 | No run |
| Tue 14 July | Wed 15 July 00:15 | Wed 15 July 00:15 | Wed 15 July 00:15 |

Ship immutable calendar snapshots with the deployment, record their content hashes and keep scheduling free of network calls. Reject unknown revisions and flag a calendar nearing its coverage limit. For manual runs, choose the most recent eligible interval whose delay has elapsed. For example, a manual Orders run at 01:00 UTC on 14 July under `orders.r2` covers Friday 10 July.

Implement `next_dagrun_info`, `infer_manual_data_interval`, `serialize` and `deserialize`. Persist a format version, calendar revision, time zone and delay. Use timezone-aware local day boundaries and test daylight-saving changes, start and end restrictions, both catchup settings and manual triggers. [Airflow timetable guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/timetable.html)

## Packaging and Airflow discovery

Build and test the wheel from the root of `dagfoundry/dagfoundry-plugins`. Publish it with its extension catalog once a pilot is ready. A timetable-only environment installs the base package. An environment running container tasks installs `dagfoundry-plugins[docker]` with a tested Docker provider. Keep optional imports out of package initialization and plugin discovery.

```text
dagfoundry-plugins/
├── pyproject.toml
├── catalog/
│   ├── extensions.json
│   └── schemas/
├── src/dagfoundry_plugins/
│   ├── plugin.py
│   ├── operators/docker.py
│   └── timetables/business_day.py
└── tests/
    ├── calendars/
    ├── dags/
    ├── integration/container/
    └── compatibility/
```

DAG authors import operators, sensors, hooks and notifiers from their Python modules. Register the timetable through a small `AirflowPlugin` class discovered from the installed package. [Airflow public interfaces](https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html) · [Plugin entry points](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/plugins.html#plugins-as-python-packages)

```toml
[project.entry-points."airflow.plugins"]
dagfoundry_shared = "dagfoundry_plugins.plugin:DagFoundrySharedPlugin"
```

```python
from airflow.plugins_manager import AirflowPlugin
from dagfoundry_plugins.timetables.business_day import BusinessDayTimetable

class DagFoundrySharedPlugin(AirflowPlugin):
    name = "dagfoundry_shared"
    timetables = [BusinessDayTimetable]
```

If a later hook needs a discoverable custom connection type, add provider metadata through the separate `apache_airflow_provider` entry point. Keep the timetable registered once. [Creating a custom Airflow provider](https://airflow.apache.org/docs/apache-airflow-providers/howto/create-custom-providers.html)

## How teams contribute and adopt changes

1. **Propose.** A team documents the use case, owner, supported inputs, behavior, failure modes and example consumers. Keep project-specific logic with the team. Use a separate distribution for an independent release cycle and separate environments for incompatible dependencies.
2. **Register.** Reserve a unique, namespaced reference such as `platform.business_day@1`. The catalog records kind, maintainer, scope, parameter schema, implementation binding, dependencies, supported targets and deprecation status. Reject duplicate references, plugin names and conflicting bindings in CI.
3. **Review.** Component owners maintain behavior and regression fixtures. Platform maintainers own package compatibility, shared registrations and releases. Include an affected DAG list, before-and-after schedules or task changes, and migration instructions for breaking changes.
4. **Adopt.** Teams select a major version of each component. For example, changing which data interval a timetable assigns to a manual run warrants `platform.business_day@2`. One wheel can ship both `@1` and `@2` while teams migrate. Pin one compatible set of exact package versions and hashes per Airflow environment.
5. **Retire.** Mark deprecated references with a replacement. Keep old import paths and deserializers until the deployed DAG inventory, outstanding runs, deferred tasks and rollback window allow removal.

**Ownership and visibility.** Leave `team_name` unset on the shared plugin so all teams can use it. For a team-specific timetable, use a separate plugin registration with `team_name` only in a deployment with Airflow multi-team mode enabled. Verify bundle ownership and avoid registering the same class globally. Airflow ignores this setting with multi-team mode off. Listeners receive events across teams. Enforce data permissions through runtime identities and backend access controls. [Airflow multi-team plugin behavior](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/plugins.html#multi-team-deployments)

### Future compiler integration

The current [schedule schema](../../dagfoundry/docs/schema.md#schedule) accepts strings, null and the two exchange timetables. The following fragment proposes a future schedule binding. The adapter supplies `timezone` from the pipeline.

```yaml
pipeline:
  name: order_ingestion
  start_date: "2026-01-01"
  timezone: UTC
  schedule:
    uses: platform.business_day@1
    with:
      calendar: orders.r2
      delay_minutes: 15
```

Publish the static catalog and schemas alongside the wheel. Offline validation reads a pinned local copy, verifies the extension kind, parameters and allowed scope, and reports unknown IDs at their source. Allow only reviewed bindings. Pipeline YAML cannot supply arbitrary import paths. Existing ETL references such as `database.extract@1` keep their [operation contracts](../../dagfoundry-container/docs/dagfoundry-container.md#operator-and-container-contract) and map to the shared operator.

Record the package, provider, catalog and calendar versions and hashes in the deployment manifest, plus the image digest for container tasks. Offline review identifies changed inputs and their consumers. A separate test in the pinned Airflow environment computes actual schedule differences over a fixed date range and verifies dynamic and exported DAGs.

## Rollout

| Step | Acceptance test |
| --- | --- |
| 1. Package and register the timetable | Pin the initial test environment to match the [compiler's Airflow 3.4.1 and Python 3.13 target](../../dagfoundry/pyproject.toml). On Linux, install the wheel without Docker. `airflow plugins` shows one shared registration. A serialized DAG round trip preserves the dates above. |
| 2. Add the Docker operator | Install the Docker extra. Import both pilot DAGs without the compiler. Run the [container recovery test](../../dagfoundry-container/docs/dagfoundry-container.md#implementation-plan) with the shared class. |
| 3. Exercise team boundaries | Both teams can use shared components. A team-scoped test timetable is rejected for another team's bundle when multi-team mode is enabled. Only the intended Orders interval changes in the calendar test. |
| 4. Add compiler support | The offline suite passes without Airflow or the plugins package. Generated and hand-written DAGs agree on task arguments, dependencies, data intervals and run times. |
| 5. Rehearse an upgrade and rollback | Verify the new release reads existing serialized state. Deploy compatible code before changing DAGs. Restore the earlier DAGs and calendars before retiring any class required by new state. |

Roll out the locked packages to the DAG processors, schedulers, API servers, workers and any triggerers that need them. Restart affected long-running processes and check plugin discovery, DAG import errors and the next planned runs before expanding the rollout. Retain a compatible wheel, DAG bundle, calendars and image digest for rollback. [Airflow plugin loading](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/plugins.html#when-are-plugins-re-loaded)
