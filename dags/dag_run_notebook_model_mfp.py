"""Retrain the model with Papermill after enough new ClickHouse rows arrive."""
import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import dag

logger = logging.getLogger("airflow.task")

CH_CONN_ID = "clickhouse_mfp"
CH_DATABASE = "erp_ai4i"
CH_TABLE = "machine_operation"
NEW_ROWS_THRESHOLD = 1000
LAST_TRAINED_COUNT_KEY = "mfp_last_trained_clickhouse_count"
DEFAULT_NOTEBOOK_DIR = Path(__file__).resolve().parents[2] / "notebook"
NOTEBOOK_DIR = Path(
    os.getenv("MFP_NOTEBOOK_DIR", str(DEFAULT_NOTEBOOK_DIR))
).expanduser()
NOTEBOOK_PATH = NOTEBOOK_DIR / "SMOTE_ai4i2020_xgboost_machine_failure_gridsearch.ipynb"
NOTEBOOK_KERNEL = os.getenv("MFP_NOTEBOOK_KERNEL", "mfp")
RUNS_DIR = NOTEBOOK_DIR / "runs"


def _clickhouse_row_count() -> int:
    import clickhouse_connect
    from airflow.sdk import BaseHook

    connection = BaseHook.get_connection(CH_CONN_ID)
    extra = json.loads(connection.extra) if connection.extra else {}
    client = clickhouse_connect.get_client(
        host=connection.host or "127.0.0.1",
        port=int(connection.port or 8123),
        username=connection.login or "default",
        password=connection.password or "",
        database=connection.schema or CH_DATABASE,
        secure=bool(extra.get("secure", False)),
        connect_timeout=10,
    )
    try:
        result = client.query(f"SELECT count() FROM {CH_TABLE}")
        return int(result.result_rows[0][0])
    finally:
        client.close()


def _choose_training_branch(**context) -> str:
    from airflow.sdk import Variable

    current_count = _clickhouse_row_count()
    previous_count = int(Variable.get(LAST_TRAINED_COUNT_KEY, default_var="0"))

    if current_count < previous_count:
        logger.warning(
            "ClickHouse row count decreased from %d to %d; resetting training checkpoint.",
            previous_count,
            current_count,
        )
        previous_count = current_count
        Variable.set(LAST_TRAINED_COUNT_KEY, str(current_count))

    new_rows = current_count - previous_count
    context["ti"].xcom_push(key="clickhouse_row_count", value=current_count)
    logger.info(
        "ClickHouse rows: total=%d, new_since_last_training=%d, threshold=%d",
        current_count,
        new_rows,
        NEW_ROWS_THRESHOLD,
    )
    return "run_papermill" if new_rows >= NEW_ROWS_THRESHOLD else "skip_training"


def _run_papermill(**context) -> str:
    import papermill as pm
    from airflow.sdk import BaseHook

    if not NOTEBOOK_PATH.is_file():
        raise FileNotFoundError(f"Training notebook not found: {NOTEBOOK_PATH}")

    connection = BaseHook.get_connection(CH_CONN_ID)
    notebook_env = {
        "DATA_SOURCE": "clickhouse",
        "CH_HOST": connection.host or "127.0.0.1",
        "CH_PORT": str(connection.port or 8123),
        "CH_USER": connection.login or "default",
        "CH_PASSWORD": connection.password or "",
        "CH_DATABASE": connection.schema or CH_DATABASE,
        "CH_TABLE": CH_TABLE,
    }
    original_env = {key: os.environ.get(key) for key in notebook_env}
    os.environ.update(notebook_env)
    try:
        RUNS_DIR.mkdir(parents=True, exist_ok=True)
        output_path = RUNS_DIR / f"run_{context['ts_nodash']}.ipynb"
        pm.execute_notebook(
            str(NOTEBOOK_PATH),
            str(output_path),
            cwd=str(NOTEBOOK_DIR),
            kernel_name=NOTEBOOK_KERNEL,
            log_output=True,
        )
    finally:
        for key, value in original_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    return str(output_path)


def _save_training_checkpoint(**context) -> None:
    from airflow.sdk import Variable

    row_count = context["ti"].xcom_pull(
        task_ids="check_clickhouse_threshold",
        key="clickhouse_row_count",
    )
    if row_count is None:
        raise RuntimeError("ClickHouse row count checkpoint was not returned by the check task")
    Variable.set(LAST_TRAINED_COUNT_KEY, str(row_count))
    logger.info("Saved training checkpoint at %s ClickHouse rows.", row_count)


@dag(
    dag_id="run_notebook_model_mfp",
    description="Run the Papermill training notebook after at least 1000 new ClickHouse rows",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    tags=["ml", "papermill", "clickhouse", "retraining"],
)
def run_notebook_model_mfp():
    check_threshold = BranchPythonOperator(
        task_id="check_clickhouse_threshold",
        python_callable=_choose_training_branch,
    )
    run_papermill = PythonOperator(
        task_id="run_papermill",
        python_callable=_run_papermill,
        execution_timeout=timedelta(hours=5),
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    save_checkpoint = PythonOperator(
        task_id="save_training_checkpoint",
        python_callable=_save_training_checkpoint,
    )
    skip_training = EmptyOperator(task_id="skip_training")

    check_threshold >> [run_papermill, skip_training]
    run_papermill >> save_checkpoint


run_notebook_model_mfp()
