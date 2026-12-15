import json
import urllib.request
from datetime import datetime

from airflow.sdk import dag, task
from kafka import KafkaConsumer


import os
SCRIPT_URL = os.environ.get("ATTENDANCE_SCRIPT_URL")


@dag(
    dag_id="attendance_pipeline",
    start_date=datetime(2026, 12, 15),
    schedule=None,
    catchup=False,
    tags=["attendance", "student"],
)
def attendance_pipeline():

    @task
    def collect_attendance():
        consumer = KafkaConsumer(
            "attendance",
            bootstrap_servers="localhost:9092",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=10000,
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            group_id="airflow_attendance_group",
        )

        records = []

        for message in consumer:
            records.append(message.value)
            print("Received:", message.value)

        consumer.close()
        return records

    @task
    def process_attendance(records):
        for record in records:
            print(
                f"{record['student_id']} - "
                f"{record['name']} - {record['status']}"
            )
        return records

    @task
    def save_to_google_sheets(records):
        for record in records:
            data = json.dumps(record).encode("utf-8")

            request = urllib.request.Request(
                SCRIPT_URL,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )

            with urllib.request.urlopen(request, timeout=30) as response:
                print("Google Sheets:", response.read().decode("utf-8"))

    attendance = collect_attendance()
    processed = process_attendance(attendance)
    save_to_google_sheets(processed)


attendance_pipeline()
