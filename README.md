# Student Attendance Management System

## Project Overview
This project manages student attendance using Apache Kafka, Apache Airflow, Python, and Google Sheets.

## Technologies Used
- Python
- Apache Kafka
- Apache Airflow
- FastAPI
- Google Sheets
- Google Apps Script

## Project Workflow
1. Attendance records are sent through Kafka.
2. Airflow collects attendance records.
3. Attendance data is processed.
4. Processed records are sent to Google Sheets.
5. Google Sheets stores student attendance details.

## Project Files
- producer.py – Sends attendance records.
- consumer.py – Consumes attendance records.
- main.py – FastAPI application.
- attendance_dag.py – Airflow DAG.
- requirements.txt – Python dependencies.

## Setup
Install dependencies:

pip install -r requirements.txt

Configure Kafka and start the Kafka server.

Configure the Google Apps Script URL using environment variables:
- AIRFLOW_SCRIPT_URL
- CONSUMER_SCRIPT_URL

Run the project using the appropriate Kafka and Airflow services.

## Author
Student Project
