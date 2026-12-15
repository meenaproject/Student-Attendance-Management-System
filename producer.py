
from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

attendance_records = [
    {"student_id": 101, "name": "Arun", "status": "Present"},
    {"student_id": 102, "name": "Divya", "status": "Absent"},
    {"student_id": 103, "name": "Priya", "status": "Present"}
]

for record in attendance_records:
    producer.send('attendance', value=record)
    print("Attendance sent:", record)
    time.sleep(1)

producer.flush()
producer.close()

