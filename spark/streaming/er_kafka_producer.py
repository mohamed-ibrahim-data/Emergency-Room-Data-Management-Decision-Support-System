import argparse
from datetime import datetime, timedelta
import json
import os
import random
import time
import uuid

from kafka import KafkaProducer

TOPIC_NAME = "er-streaming-data"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
FMT = "%Y-%m-%d %H:%M:%S"

FIRST_NAMES_M = ["Ahmed", "Mohamed", "Omar", "Youssef", "Karim", "Tarek", "Hassan", "Ali"]
FIRST_NAMES_F = ["Nour", "Sara", "Mariam", "Salma", "Hana", "Laila", "Noha", "Amina"]
LAST_NAMES = ["Hassan", "Ibrahim", "Mahmoud", "Mostafa", "Elsayed", "Adel", "Farouk", "Nabil"]
JOBS = ["Engineer", "Teacher", "Accountant", "Pharmacist", "Technician", "Clerk", "Driver"]
INSURANCES = ["Private Insurance", "Medicare", "Medicaid", "Self-Pay / Uninsured"]
INSURANCE_WEIGHTS = [50, 22, 18, 10]

ESI_LEVELS = {
    1: "1 - Resuscitation",
    2: "2 - Emergent",
    3: "3 - Urgent",
    4: "4 - Less urgent",
    5: "5 - Non-urgent",
}
ESI_WEIGHTS = {1: 5, 2: 17, 3: 40, 4: 28, 5: 10}
ESI_COMPLAINTS = {
    1: ["Respiratory distress", "Anaphylaxis", "Sepsis symptoms", "Chest pain", "Seizure"],
    2: ["Chest pain", "Shortness of breath", "Altered mental status", "Syncope", "Head injury"],
    3: ["Abdominal pain", "Fever", "Headache", "Vomiting", "Fracture", "Dehydration"],
    4: ["Back pain", "Sore throat", "Laceration", "Sprain", "Dysuria", "Rash"],
    5: ["Sore throat", "Rash", "Nasal congestion", "Dental pain", "Medication refill"],
}
VITALS = {
    1: dict(hr=(120, 180), rr=(30, 50), spo2=(70, 90), sbp=(60, 90), temp=(35.0, 41.0)),
    2: dict(hr=(100, 150), rr=(22, 35), spo2=(85, 95), sbp=(85, 190), temp=(35.5, 40.5)),
    3: dict(hr=(75, 110), rr=(14, 22), spo2=(93, 99), sbp=(100, 165), temp=(36.0, 39.5)),
    4: dict(hr=(60, 100), rr=(12, 20), spo2=(95, 100), sbp=(105, 155), temp=(36.0, 38.5)),
    5: dict(hr=(55, 95), rr=(10, 18), spo2=(97, 100), sbp=(105, 145), temp=(36.0, 37.8)),
}
OUTCOMES = [
    "Hospital Admission",
    "ICU Admission",
    "Discharged",
    "Transfer to Another Facility",
    "Left Without Being Seen",
    "Death",
]
OUTCOME_WEIGHTS = {
    1: [35, 25, 8, 12, 2, 18],
    2: [35, 12, 33, 12, 7, 1],
    3: [24, 3, 60, 6, 6.9, 0.1],
    4: [6, 0, 85, 2, 7, 0],
    5: [2, 0, 89, 1, 8, 0],
}
BLOOD_TYPES = {"O+": 37, "A+": 34, "B+": 9, "AB+": 3, "O-": 7, "A-": 6, "B-": 2, "AB-": 1}
HISTORY = ["Hypertension", "Type 2 diabetes", "Asthma", "COPD", "Coronary artery disease"]
ALLERGIES = ["Penicillin", "Sulfa drugs", "NSAIDs", "Latex", "Peanuts", "Aspirin"]
MEDICATIONS = ["Metformin", "Lisinopril", "Amlodipine", "Atorvastatin", "Omeprazole"]


def generate_er_visit(seen_patients: list[dict], live_mode: bool = True) -> dict:
    """Generates one synthetic ER visit event with realistic vitals and timestamps."""
    # 10% chance of a returning patient from the current session
    if seen_patients and random.random() < 0.10:
        patient = random.choice(seen_patients)
    else:
        gender = random.choice(["Male", "Female"])
        patient = {
            "patient_id": f"STRM-PT-{uuid.uuid4().hex[:8].upper()}",
            "first_name": random.choice(FIRST_NAMES_M if gender == "Male" else FIRST_NAMES_F),
            "last_name": random.choice(LAST_NAMES),
            "age": random.randint(1, 90),
            "gender": gender,
            "blood_type": random.choices(list(BLOOD_TYPES), weights=list(BLOOD_TYPES.values()))[0],
            "insurance": random.choices(INSURANCES, weights=INSURANCE_WEIGHTS)[0],
        }
        seen_patients.append(patient)
        if len(seen_patients) > 500:
            seen_patients.pop(0)

    age = patient["age"]
    last_name = patient["last_name"]
    esi = random.choices(list(ESI_WEIGHTS), weights=list(ESI_WEIGHTS.values()))[0]
    complaint = random.choice(ESI_COMPLAINTS[esi])
    v = VITALS[esi]

    now = datetime.now()
    if live_mode:
        arrival = now - timedelta(minutes=random.randint(0, 15))
    else:
        arrival = now - timedelta(minutes=random.randint(60, 480))

    triage = arrival + timedelta(minutes=random.randint(1, 12))
    treatment = triage + timedelta(minutes=random.randint(4, 30))
    discharge = treatment + timedelta(minutes=random.randint(20, 160))

    visit_id = f"STRM-{now.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6].upper()}"

    return {
        "visit_id": visit_id,
        "patient_id": patient["patient_id"],
        "F.name": patient["first_name"],
        "L.name": last_name,
        "age": age,
        "gender": patient["gender"],
        "insurance": patient["insurance"],
        "address": f"{random.randint(1, 200)} El-Tahrir St, Cairo",
        "Phone": f"010{random.randint(10000000, 99999999)}",
        "blood_type": patient["blood_type"],
        "Patient_history": "None reported" if random.random() < 0.4 else ", ".join(random.sample(HISTORY, random.randint(1, 2))),
        "allergies": "None reported" if random.random() < 0.8 else random.choice(ALLERGIES),
        "medications": "None reported" if random.random() < 0.5 else random.choice(MEDICATIONS),
        "Job": "None (child)" if age < 6 else ("Student" if age < 18 else ("Retired" if age >= 65 else random.choice(JOBS))),
        "Emergency_contact": f"{random.choice(FIRST_NAMES_M + FIRST_NAMES_F)} {last_name}",
        "Emergency_contact_phone": f"011{random.randint(10000000, 99999999)}",
        "Chief_complaint": complaint,
        "Triage_level": ESI_LEVELS[esi],
        "Heart_rate": random.randint(*v["hr"]),
        "Resp_rate": random.randint(*v["rr"]),
        "SpO2": random.randint(*v["spo2"]),
        "Systolic_BP": random.randint(*v["sbp"]),
        "Temperature_C": round(random.uniform(*v["temp"]), 1),
        "Glucose_mgdl": random.randint(70, 160),
        "arrival_time": arrival.strftime(FMT),
        "Triage_time": triage.strftime(FMT),
        "Treatment_time": treatment.strftime(FMT),
        "Discharge_time": discharge.strftime(FMT),
        "door_to_triage_min": int((triage - arrival).total_seconds() // 60),
        "door_to_provider_min": int((treatment - arrival).total_seconds() // 60),
        "length_of_stay_min": int((discharge - arrival).total_seconds() // 60),
        "Outcome": random.choices(OUTCOMES, weights=OUTCOME_WEIGHTS[esi])[0],
    }


def main():
    parser = argparse.ArgumentParser(description="ER Kafka Streaming Visit Producer")
    parser.add_argument("--count", type=int, default=20, help="Number of ER visits to send (ignored with --continuous)")
    parser.add_argument("--delay", type=float, default=1.0, help="Seconds between messages")
    parser.add_argument("--continuous", action="store_true", help="Continuously stream ER visits until Ctrl+C")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS, help="Kafka bootstrap server(s)")
    parser.add_argument("--no-live-timestamps", action="store_true", help="Spread timestamps 1-8 hours in the past")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap_servers],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    seen_patients: list[dict] = []
    sent = 0
    live_mode = not args.no_live_timestamps

    try:
        while args.continuous or sent < args.count:
            visit = generate_er_visit(seen_patients, live_mode=live_mode)
            future = producer.send(TOPIC_NAME, key=visit["patient_id"], value=visit)
            meta = future.get(timeout=10)
            sent += 1
            total_label = "∞" if args.continuous else str(args.count)
            print(
                f"[{sent}/{total_label}] Sent {visit['visit_id']} ({visit['patient_id']}) | "
                f"{visit['Triage_level']} | {visit['Chief_complaint']} | "
                f"HR={visit['Heart_rate']} SpO2={visit['SpO2']}% "
                f"-> partition={meta.partition}, offset={meta.offset}"
            )
            time.sleep(args.delay)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"Done! Total messages sent to Kafka: {sent}")


if __name__ == "__main__":
    main()
