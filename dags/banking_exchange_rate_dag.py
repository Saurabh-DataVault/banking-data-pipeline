
import re
from datetime import datetime, date, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from google.cloud import bigquery

from ingestion.exchange_rate_ingestion import run_ingestion

PROJECT_ID = "banking-data-pipeline-518103"

CONTROL_TABLE = (
    f"{PROJECT_ID}.bnk_metadata.t_bnk_control_table"
)


def get_file_details(file_name):

    if not file_name.startswith("raw/currency_rate/"):
        raise ValueError(f"Invalid file path: {file_name}")

    match = re.fullmatch(
        r"ExchangeRate(\d{8})\.csv",
        file_name.split("/")[-1]
    )

    if not match:
        raise ValueError(
            f"Invalid exchange-rate filename: {file_name}"
        )

    reporting_date = datetime.strptime(
        match.group(1), "%Y%m%d"
    ).date()

    return reporting_date


def calculate_monthend_file_lwd(reporting_date):

    lwd = reporting_date

    while lwd.weekday() >= 5:
        lwd -= timedelta(days=1)

    return lwd


def create_control_record(**context):

    dag_config = context["dag_run"].conf or {}

    file_name = dag_config.get("file_name")

    if not file_name:
        raise ValueError("Missing file_name in DAG configuration")

    reporting_date = get_file_details(file_name)

    # Determine whether reporting date is calendar month-end
    next_month = (
        reporting_date.replace(day=28)
        + timedelta(days=4)
    )
    month_end = next_month.replace(day=1) - timedelta(days=1)

    adhoc_run_flag = (
        "N" if reporting_date == month_end else "Y"
    )

    mode = (
        "MONTHLY" if reporting_date == month_end else "DAILY"
    )

    monthend_file_lwd = calculate_monthend_file_lwd(
        reporting_date
    )

    mkz = dag_config.get("mkz", "003")

    run_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    control_record = {
        "Reporting_date": reporting_date.isoformat(),
        "adhoc_run_flag": adhoc_run_flag,
        "run_timestamp": run_timestamp,
        "row_indicator": "GENERIC_ROW",
        "mode": mode,
        "mkz": mkz,
        "monthend_file_lwd": monthend_file_lwd.isoformat()
    }

    bq_client = bigquery.Client(project=PROJECT_ID)

    errors = bq_client.insert_rows_json(
        CONTROL_TABLE,
        [control_record]
    )

    if errors:
        raise RuntimeError(
            f"Control table insertion failed: {errors}"
        )

    print("Control record inserted successfully")
    print(control_record)

    # Pass filename to the next task through XCom
    return file_name


def execute_exchange_rate_ingestion(**context):

    file_name = context["ti"].xcom_pull(
        task_ids="create_control_record"
    )

    bq_client = bigquery.Client(project=PROJECT_ID)

    query = f"""
        SELECT
            Reporting_date,
            adhoc_run_flag,
            mkz
        FROM `{CONTROL_TABLE}`
        WHERE row_indicator = 'GENERIC_ROW'
        ORDER BY SAFE_CAST(run_timestamp AS TIMESTAMP) DESC
        LIMIT 1
    """

    query_job = bq_client.query(query)
    rows = list(query_job.result())

    if not rows:
        raise ValueError("No control record found")

    control = rows[0]

    reporting_date = control.Reporting_date
    adhoc_run = control.adhoc_run_flag
    mkz = control.mkz

    print(f"Reporting date: {reporting_date}")
    print(f"Adhoc run: {adhoc_run}")
    print(f"MKZ: {mkz}")
    print(f"File: {file_name}")

    run_ingestion(
        reporting_date=reporting_date,
        mkz=mkz,
        file_name=file_name,
        adhoc_run=adhoc_run
    )


with DAG(
    dag_id="banking_exchange_rate_dag",
    description="Banking exchange rate ingestion pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["banking", "exchange_rate", "gcp"]
) as dag:

    create_control_record_task = PythonOperator(
        task_id="create_control_record",
        python_callable=create_control_record
    )

    exchange_rate_ingestion = PythonOperator(
        task_id="exchange_rate_ingestion",
        python_callable=execute_exchange_rate_ingestion
    )

    create_control_record_task >> exchange_rate_ingestion
