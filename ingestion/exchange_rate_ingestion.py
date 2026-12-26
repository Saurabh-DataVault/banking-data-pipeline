
import csv
import io
import uuid
import argparse

from datetime import datetime, date, timezone, timedelta
from decimal import Decimal, InvalidOperation

from google.cloud import storage
from google.cloud import bigquery

from config.config import (
    PROJECT_ID,
    BUCKET_NAME,
    STAGING_DATASET,
    STAGING_TABLE,
    AUDIT_DATASET,
    AUDIT_TABLE
)


# --------------------------------------------------
# 1. READ FILE FROM GCS
# --------------------------------------------------

def read_file_from_gcs(bucket_name, file_name):

    storage_client = storage.Client(project=PROJECT_ID)

    bucket = storage_client.bucket(bucket_name)

    blob = bucket.blob(file_name)

    content = blob.download_as_bytes().decode("utf-8-sig")

    print("File downloaded successfully from GCS")

    return content


# --------------------------------------------------
# 2. VALIDATE AND TRANSFORM CSV
# --------------------------------------------------

def transform_exchange_rate(content, reporting_date, mkz):

    reader = csv.DictReader(io.StringIO(content))

    # Remove leading/trailing spaces from headers
    reader.fieldnames = [
        header.strip() for header in reader.fieldnames
    ]

    expected_columns = {
        "Date", "USD", "JPY", "CZK",
        "DKK", "GBP", "HUF", "INR"
    }

    if set(reader.fieldnames) != expected_columns:
        raise ValueError(
            f"Invalid file headers: {reader.fieldnames}"
        )

    rows = list(reader)

    if len(rows) != 1:
        raise ValueError(
            f"Expected exactly one source row, found {len(rows)}"
        )

    source = rows[0]

    # Convert source date
    source_date = datetime.strptime(
        source["Date"].strip(),
        "%d-%b-%y"
    ).date()

    date_val = source_date.strftime("%Y-%m-%d")

    currencies = ["USD", "JPY", "CZK", "DKK", "GBP", "HUF", "INR"]

    insert_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    transformed_records = []

    for currency in currencies:

        rate = source[currency].strip()

        try:
            decimal_rate = Decimal(rate)
        except InvalidOperation:
            raise ValueError(
                f"Invalid exchange rate for {currency}: {rate}"
            )

        if not decimal_rate.is_finite() or decimal_rate <= 0:
            raise ValueError(
                f"Invalid exchange rate for {currency}: {rate}"
            )

        transformed_records.append({
            "CurrencyCode": currency,
            "Exrate": rate,
            "Date_Val": date_val,
            "Reporting_date": reporting_date.isoformat(),
            "mkz": mkz,
            "insert_timestamp": insert_timestamp
        })

    print(
        f"Transformation completed: "
        f"{len(transformed_records)} currency records"
    )

    return transformed_records


# --------------------------------------------------
# 3. LOAD DATA INTO TEMPORARY BIGQUERY TABLE
# --------------------------------------------------

def load_to_temp_table(bq_client, records):

    temp_table_name = (
        f"tmp_exchange_rate_{uuid.uuid4().hex}"
    )

    temp_table_id = (
        f"{PROJECT_ID}.{STAGING_DATASET}.{temp_table_name}"
    )

    schema = [
        bigquery.SchemaField("CurrencyCode", "STRING"),
        bigquery.SchemaField("Exrate", "STRING"),
        bigquery.SchemaField("Date_Val", "STRING"),
        bigquery.SchemaField("Reporting_date", "DATE"),
        bigquery.SchemaField("mkz", "STRING"),
        bigquery.SchemaField("insert_timestamp", "STRING")
    ]

    table = bigquery.Table(temp_table_id, schema=schema)

    table.expires = datetime.now(timezone.utc) + timedelta(hours=2)

    bq_client.create_table(table)

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition="WRITE_TRUNCATE"
    )

    load_job = bq_client.load_table_from_json(
        records,
        temp_table_id,
        job_config=job_config
    )

    load_job.result()

    print("Temporary BigQuery table loaded successfully")

    return temp_table_id


# --------------------------------------------------
# 4. OVERWRITE EXISTING REPORTING DATE + MKZ
# --------------------------------------------------

def overwrite_staging_data(
    bq_client,
    temp_table_id,
    reporting_date,
    mkz
):

    target_table = (
        f"{PROJECT_ID}.{STAGING_DATASET}.{STAGING_TABLE}"
    )

    query = f"""
    BEGIN TRANSACTION;

    DELETE FROM `{target_table}`
    WHERE Reporting_date = @reporting_date
      AND mkz = @mkz;

    INSERT INTO `{target_table}`
    (
        CurrencyCode,
        Exrate,
        Date_Val,
        Reporting_date,
        mkz,
        insert_timestamp
    )
    SELECT
        CurrencyCode,
        Exrate,
        Date_Val,
        Reporting_date,
        mkz,
        insert_timestamp
    FROM `{temp_table_id}`;

    COMMIT TRANSACTION;
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "reporting_date",
                "DATE",
                reporting_date
            ),
            bigquery.ScalarQueryParameter(
                "mkz",
                "STRING",
                mkz
            )
        ]
    )

    query_job = bq_client.query(
        query,
        job_config=job_config
    )

    query_job.result()

    print(
        f"Staging table overwritten for "
        f"{reporting_date} and MKZ {mkz}"
    )


# --------------------------------------------------
# 5. WRITE EVENT LOG
# --------------------------------------------------

def write_event_log(
    bq_client,
    feed_name,
    gcs_uri,
    reporting_date,
    mkz,
    adhoc_run
):

    event_table = (
        f"{PROJECT_ID}.{AUDIT_DATASET}.{AUDIT_TABLE}"
    )

    event_record = {
        "feed_name": feed_name,
        "feed_type": "CURRENCY_RATE",
        "feed_src_location": gcs_uri,
        "feed_status": "SUCCESS",
        "reporting_date": reporting_date.isoformat(),
        "mkz": mkz,
        "adhoc_run": adhoc_run,
        "creation_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    errors = bq_client.insert_rows_json(
        event_table,
        [event_record]
    )

    if errors:
        raise RuntimeError(
            f"Event log insertion failed: {errors}"
        )

    print("Event log updated successfully")


# --------------------------------------------------
# 6. MAIN PROCESS
# --------------------------------------------------


def run_ingestion(reporting_date, mkz, file_name, adhoc_run="N"):

    if not file_name.startswith("raw/currency_rate/"):
        raise ValueError(
            f"Invalid GCS file path: {file_name}"
        )

    if not file_name.endswith(".csv"):
        raise ValueError(
            f"Invalid file format: {file_name}"
        )

    gcs_uri = f"gs://{BUCKET_NAME}/{file_name}"

    feed_name = file_name.rsplit("/", 1)[-1]

    bq_client = bigquery.Client(project=PROJECT_ID)
    temp_table_id = None

    try:
        content = read_file_from_gcs(BUCKET_NAME, file_name)

        records = transform_exchange_rate(
            content, reporting_date, mkz
        )

        temp_table_id = load_to_temp_table(
            bq_client, records
        )

        overwrite_staging_data(
            bq_client, temp_table_id, reporting_date, mkz
        )

        write_event_log(
            bq_client,
            feed_name,
            gcs_uri,
            reporting_date,
            mkz,
            adhoc_run
        )

        print("Exchange rate ingestion completed successfully")

    finally:
        if temp_table_id:
            bq_client.delete_table(
                temp_table_id, not_found_ok=True
            )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--reporting-date", required=True)
    parser.add_argument("--mkz", required=True)
    parser.add_argument("--adhoc-run", default="N")
    parser.add_argument("--file-name", required=True)

    args = parser.parse_args()

    reporting_date = date.fromisoformat(args.reporting_date)

    run_ingestion(
    reporting_date,
    args.mkz,
    args.file_name,
    args.adhoc_run
)


if __name__ == "__main__":
    main()
