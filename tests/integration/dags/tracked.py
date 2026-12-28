"""A DAG for test_airflow.py. Airflow only runs DAGs that it finds in its DAG folder."""

from airflow.sdk import task

from dagfoundry_plugins.tracking import tracked_dag


@tracked_dag(dag_id="tracked", schedule=None)
def tracked() -> None:
    @task  # type: ignore[untyped-decorator, unused-ignore]
    def square(number: int) -> int:
        return number * number

    square.expand(number=[1, 2, 3])


tracked()
