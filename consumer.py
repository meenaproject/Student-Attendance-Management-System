from kafka import KafkaConsumer
import json
import urllib.request

SHEET_URL = os.environ.get("CONSUMER_SCRIPT_URL")

consumer = KafkaConsumer(
    'attendance',
    bootstrap_servers='localhost:9092',
    group_id='attendance-sheet-group',
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Waiting for attendance records...\n")

for message in consumer:
    record = message.value

    print(
        f"Student ID: {record['student_id']} | "
        f"Name: {record['name']} | "
        f"Status: {record['status']}"
    )

    try:
        data = json.dumps(record).encode('utf-8')

        request = urllib.request.Request(
            SHEET_URL,
            data=data,
            headers={'Content-Type': 'application/json'},
            method='POST'
        )

        with urllib.request.urlopen(request, timeout=30) as response:
            print("Google Sheets:", response.read().decode('utf-8'))

    except Exception as error:
        print("Google Sheets Error:", error)
