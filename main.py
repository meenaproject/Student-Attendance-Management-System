from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from kafka import KafkaProducer
import json

app = FastAPI(title="Student Attendance System")

app.mount("/static", StaticFiles(directory="static"), name="static")

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

class StudentAttendance(BaseModel):
    student_id: int
    name: str
    status: str

@app.get("/")
def home():
    return FileResponse("static/index.html")

@app.post("/attendance")
def mark_attendance(student: StudentAttendance):
    if student.status not in ["Present", "Absent"]:
        return {"error": "Status must be Present or Absent"}

    record = student.model_dump()
    producer.send("attendance", value=record)
    producer.flush()

    return {
        "message": "Attendance sent successfully",
        "data": record
    }
