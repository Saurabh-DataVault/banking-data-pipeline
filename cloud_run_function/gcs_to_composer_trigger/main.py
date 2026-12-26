
import os
import json
import base64
import logging
import requests

import google.auth
from google.auth.transport.requests import AuthorizedSession
import functions_framework
from datetime import datetime, timezone


# Configuration
COMPOSER_AIRFLOW_URL = os.environ.get("COMPOSER_AIRFLOW_URL")
DAG_ID = "banking_exchange_rate_dag"
EXPECTED_BUCKET = "banking-data-landing-bucket-raw"


@functions_framework.cloud_event
def trigger_composer_dag(cloud_event):

    try:
        # Step 1: Read the Pub/Sub event envelope
        event_data = cloud_event.data
        message = event_data.get("message", {})

        # Step 2: Decode Base64 GCS notification
        encoded_data = message.get("data")

        if not encoded_data:
            raise ValueError("Pub/Sub message data is missing")

        decoded_data = base64.b64decode(encoded_data).decode("utf-8")
        gcs_event = json.loads(decoded_data)

        # Step 3: Extract GCS object details
        bucket_name = gcs_event.get("bucket")
        file_name = gcs_event.get("name")

        logging.info(f"Received event: {cloud_event['type']}")
        logging.info(f"Bucket: {bucket_name}")
        logging.info(f"File: {file_name}")

        # Step 4: Validate bucket and file
        if bucket_name != EXPECTED_BUCKET:
            logging.info("Ignoring event from unexpected bucket")
            return

        if not file_name:
            raise ValueError("GCS object name is missing")

        if not file_name.startswith("raw/currency_rate/"):
            logging.info("Ignoring file outside currency rate folder")
            return

        if not file_name.lower().endswith(".csv"):
            logging.info("Ignoring non-CSV file")
            return

        if not COMPOSER_AIRFLOW_URL:
            raise ValueError("COMPOSER_AIRFLOW_URL is missing")

        # Step 5: Authenticate using Cloud Run service account
        credentials, project_id = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )

        session = AuthorizedSession(credentials)

        # Step 6: Build Airflow 3 REST API endpoint
        airflow_endpoint = (
            f"{COMPOSER_AIRFLOW_URL.rstrip('/')}"
            f"/api/v2/dags/{DAG_ID}/dagRuns"
        )

        # Step 7: Trigger the DAG
        payload = {
            "logical_date": datetime.now(timezone.utc).isoformat(),
            "conf": {
                "file_name": file_name,
                "mkz": "003"
            }
        }

        response = session.post(
            airflow_endpoint,
            json=payload,
            timeout=60
        )

        print(f"Airflow HTTP Status: {response.status_code}")
        print(f"Airflow Response Body: {response.text}")

        if not response.ok:
         raise RuntimeError(
             f"Composer API rejected DAG trigger: "
             f"{response.status_code} - {response.text}"
    )

        logging.info("Airflow DAG triggered successfully")

    except Exception:
        logging.exception("Failed to trigger Composer DAG")
        raise
