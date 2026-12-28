"""Point Airflow at the test DAGs. Airflow reads these settings when it is first imported."""

import os
from pathlib import Path

os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(Path(__file__).parent / "dags")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"
