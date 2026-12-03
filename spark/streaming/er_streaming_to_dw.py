"""
er_streaming_to_dw.py
=====================
Reads live ER visit JSON events from Kafka topic `er-streaming-data` via
Spark Structured Streaming, optionally archives raw parsed events to Bronze
Parquet (`/opt/data/bronze/er_streaming`), and upserts visits + vital signs
into the PostgreSQL Star Schema (`er_data_warehouse`: dim_patient, dim_time,
dim_diagnosis, dim_department, fact_er_visit, fact_er_vitals).
"""

from datetime import date, datetime
import os
import re

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_NAME = "er-streaming-data"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints/er_streaming_to_dw")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")
SAVE_BRONZE = os.getenv("SAVE_BRONZE", "true").lower() in ("1", "true", "yes")
BRONZE_STREAM_DIR = os.getenv("BRONZE_STREAM_DIR", "/opt/data/bronze/er_streaming")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "er_data_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "er_admin")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "er_password")

DT_FORMAT = "%Y-%m-%d %H:%M:%S"

# Align legacy producer outcome labels with the Star Schema batch taxonomy
OUTCOME_MAP = {
    "Admitted": "Hospital Admission",
    "Transferred": "Transfer to Another Facility",
    "Deceased": "Death",
    "Left against medical advice": "Left Without Being Seen",
}

# Maps streaming Chief_complaint values to ICD-10-compatible diagnosis records
COMPLAINT_DIAGNOSIS_MAP = {
    "Chest pain": ("R07.9", "Chest Pain", "Symptoms & Signs"),
    "Syncope": ("R55", "Syncope", "Symptoms & Signs"),
    "Anaphylaxis": ("T78.2XXA", "Anaphylaxis", "Allergy / Immunology"),
    "Sepsis symptoms": ("A41.9", "Sepsis", "Infectious Disease"),
    "Respiratory distress": ("J96.00", "Acute Respiratory Distress", "Respiratory"),
    "Shortness of breath": ("R06.02", "Shortness of Breath", "Respiratory"),
    "Headache": ("G43.909", "Migraine / Headache", "Neurological"),
    "Seizure": ("R56.9", "Seizure", "Neurological"),
    "Altered mental status": ("R41.82", "Altered Mental Status", "Neurological"),
    "Head injury": ("S09.90XA", "Head Injury", "Trauma / Injury"),
    "Fracture": ("S52.509A", "Distal Radius Fracture", "Trauma / Injury"),
    "Laceration": ("S61.419A", "Hand Laceration", "Trauma / Injury"),
    "Sprain": ("S93.409A", "Ankle / Joint Sprain", "Trauma / Injury"),
    "Abdominal pain": ("R10.9", "Abdominal Pain", "Gastrointestinal"),
    "Vomiting": ("R11.10", "Vomiting", "Gastrointestinal"),
    "Dehydration": ("E86.0", "Dehydration", "Endocrine / Metabolic"),
    "Back pain": ("M54.50", "Low Back Pain", "Musculoskeletal"),
    "Fever": ("R50.9", "Fever", "Symptoms & Signs"),
    "Sore throat": ("J02.9", "Acute Pharyngitis", "Respiratory"),
    "Nasal congestion": ("J06.9", "Upper Respiratory Infection", "Respiratory"),
    "Dysuria": ("N39.0", "Urinary Tract Infection", "Genitourinary"),
    "Rash": ("R21", "Rash and Nonspecific Skin Eruption", "Dermatological"),
    "Dental pain": ("K08.89", "Dental Pain", "Dental / Oral"),
    "Medication refill": ("Z76.0", "Issue of Repeat Prescription", "Administrative / Other"),
}

er_schema = StructType([
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("F.name", StringType(), True),
    StructField("L.name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("insurance", StringType(), True),
    StructField("blood_type", StringType(), True),
    StructField("Chief_complaint", StringType(), True),
    StructField("Triage_level", StringType(), True),
    StructField("Heart_rate", IntegerType(), True),
    StructField("Resp_rate", IntegerType(), True),
    StructField("SpO2", IntegerType(), True),
    StructField("Systolic_BP", IntegerType(), True),
    StructField("Temperature_C", DoubleType(), True),
    StructField("Glucose_mgdl", IntegerType(), True),
    StructField("arrival_time", StringType(), True),
    StructField("Triage_time", StringType(), True),
    StructField("Treatment_time", StringType(), True),
    StructField("Discharge_time", StringType(), True),
    StructField("door_to_triage_min", IntegerType(), True),
    StructField("door_to_provider_min", IntegerType(), True),
    StructField("length_of_stay_min", IntegerType(), True),
    StructField("Outcome", StringType(), True),
])


def parse_dt(value: str | None) -> datetime:
    """Parses producer timestamp strings, falling back to current minute."""
    if value:
        try:
            return datetime.strptime(value.strip(), DT_FORMAT).replace(second=0, microsecond=0)
        except ValueError:
            pass
    return datetime.now().replace(second=0, microsecond=0)


def derive_dob(age: int | None) -> date | None:
    """Estimates date_of_birth from integer age."""
    if age is None or age < 0 or age > 120:
        return None
    today = date.today()
    birth_year = max(1900, today.year - age)
    try:
        return today.replace(year=birth_year)
    except ValueError:
        return date(birth_year, 2, 28)


def parse_triage_level(raw_triage: str | None) -> int | None:
    """Extracts integer 1..5 from strings like '3 - Urgent'."""
    if not raw_triage:
        return None
    match = re.search(r"[1-5]", str(raw_triage))
    return int(match.group(0)) if match else None


def normalize_outcome(raw_outcome: str | None) -> str:
    """Maps legacy streaming outcomes to unified Star Schema disposition labels."""
    clean = (raw_outcome or "Unknown").strip()
    return OUTCOME_MAP.get(clean, clean)[:50]


def resolve_diagnosis(complaint: str | None) -> tuple[str, str, str]:
    """Maps Chief_complaint to (diagnosis_code, diagnosis_name, category)."""
    clean = (complaint or "Unknown").strip()
    if clean in COMPLAINT_DIAGNOSIS_MAP:
        return COMPLAINT_DIAGNOSIS_MAP[clean]
    slug = re.sub(r"[^A-Z0-9]+", "_", clean.upper()).strip("_")[:16] or "UNK"
    return (f"CC-{slug}", clean, "Emergency Presentation")


def resolve_department(triage_int: int | None, complaint: str | None, age: int | None) -> tuple[str, str]:
    """Maps ER visit attributes to department_name and department_type from departments.csv."""
    c = (complaint or "").strip()
    if triage_int == 1:
        return ("Resuscitation Bay", "Critical Care")
    if c == "Head injury":
        return ("Trauma Bay", "Critical Care")
    if c == "Chest pain":
        return ("Cardiac Care Unit", "Critical Care")
    if c in ("Fracture", "Sprain"):
        return ("Orthopedic & Casting", "Specialty Care")
    if age is not None and age < 16:
        return ("Pediatric Emergency", "Acute Treatment")
    if triage_int in (2, 3):
        return ("Acute Care", "Acute Treatment")
    return ("Fast Track", "Acute Treatment")


def upsert_dim_patient(cur, row) -> int:
    """Upserts patient into dim_patient and returns patient_key."""
    insurance = row["insurance"] or "Unknown"
    cur.execute(
        """
        INSERT INTO dim_patient (
            patient_id, first_name, last_name, date_of_birth, gender, blood_type, insurance
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (patient_id) DO UPDATE SET
            first_name    = COALESCE(EXCLUDED.first_name, dim_patient.first_name),
            last_name     = COALESCE(EXCLUDED.last_name, dim_patient.last_name),
            date_of_birth = COALESCE(EXCLUDED.date_of_birth, dim_patient.date_of_birth),
            gender        = COALESCE(EXCLUDED.gender, dim_patient.gender),
            blood_type    = COALESCE(EXCLUDED.blood_type, dim_patient.blood_type),
            insurance     = CASE
                WHEN EXCLUDED.insurance <> 'Unknown' THEN EXCLUDED.insurance
                ELSE dim_patient.insurance
            END
        RETURNING patient_key
        """,
        (
            row["patient_id"],
            row["first_name"],
            row["last_name"],
            derive_dob(row["age"]),
            row["gender"],
            row["blood_type"],
            insurance,
        ),
    )
    return cur.fetchone()[0]


def get_or_create_dim_time(cur, arrival_dt: datetime) -> int:
    """Looks up or inserts arrival timestamp in dim_time without requiring a UNIQUE constraint."""
    cur.execute(
        "SELECT time_key FROM dim_time WHERE full_datetime = %s LIMIT 1",
        (arrival_dt,),
    )
    existing = cur.fetchone()
    if existing:
        return existing[0]

    quarter = (arrival_dt.month - 1) // 3 + 1
    day_of_week = arrival_dt.strftime("%A")
    is_weekend = day_of_week in ("Saturday", "Sunday")

    cur.execute(
        """
        INSERT INTO dim_time (
            full_datetime, date, year, quarter, month, day, hour, day_of_week, is_weekend
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING time_key
        """,
        (
            arrival_dt,
            arrival_dt.date(),
            arrival_dt.year,
            quarter,
            arrival_dt.month,
            arrival_dt.day,
            arrival_dt.hour,
            day_of_week,
            is_weekend,
        ),
    )
    return cur.fetchone()[0]


def upsert_dim_diagnosis(cur, complaint: str | None) -> int:
    """Upserts diagnosis into dim_diagnosis and returns diagnosis_key."""
    code, name, category = resolve_diagnosis(complaint)
    cur.execute(
        "SELECT diagnosis_key FROM dim_diagnosis WHERE diagnosis_code = %s LIMIT 1",
        (code,),
    )
    existing = cur.fetchone()
    if existing:
        cur.execute(
            """
            UPDATE dim_diagnosis
            SET diagnosis_name = %s, category = %s
            WHERE diagnosis_key = %s
            """,
            (name, category, existing[0]),
        )
        return existing[0]

    cur.execute("SELECT COALESCE(MAX(diagnosis_id), 0) + 1 FROM dim_diagnosis")
    next_id = cur.fetchone()[0]
    cur.execute(
        """
        INSERT INTO dim_diagnosis (diagnosis_id, diagnosis_code, diagnosis_name, category)
        VALUES (%s, %s, %s, %s)
        RETURNING diagnosis_key
        """,
        (next_id, code, name, category),
    )
    return cur.fetchone()[0]


def upsert_dim_department(cur, triage_int: int | None, complaint: str | None, age: int | None) -> int:
    """Upserts department into dim_department and returns department_key."""
    dept_name, dept_type = resolve_department(triage_int, complaint, age)
    cur.execute(
        "SELECT department_key FROM dim_department WHERE department_name = %s LIMIT 1",
        (dept_name,),
    )
    existing = cur.fetchone()
    if existing:
        return existing[0]

    cur.execute("SELECT COALESCE(MAX(department_id), 0) + 1 FROM dim_department")
    next_id = cur.fetchone()[0]
    cur.execute(
        """
        INSERT INTO dim_department (department_id, department_name, department_type)
        VALUES (%s, %s, %s)
        RETURNING department_key
        """,
        (next_id, dept_name, dept_type),
    )
    return cur.fetchone()[0]


def upsert_fact_visit(cur, row, keys: tuple[int, int, int, int], triage_int: int | None) -> str:
    """Upserts ER visit into fact_er_visit and returns visit_id."""
    patient_key, time_key, diagnosis_key, department_key = keys
    visit_id = (row["visit_id"] or f"STRM-P{row['kafka_partition']}-O{row['kafka_offset']}")[:50]

    wait_min = max(0, row["door_to_provider_min"]) if row["door_to_provider_min"] is not None else None
    los_min = max(0, row["length_of_stay_min"]) if row["length_of_stay_min"] is not None else None
    treat_min = max(0, los_min - wait_min) if (los_min is not None and wait_min is not None) else None
    disposition = normalize_outcome(row["outcome"])

    cur.execute(
        """
        INSERT INTO fact_er_visit (
            visit_id, patient_key, arrival_time_key, diagnosis_key, department_key,
            triage_level, waiting_time_min, treatment_duration_min, length_of_stay_min,
            outcome_disposition, satisfaction_score
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (visit_id) DO UPDATE SET
            patient_key            = EXCLUDED.patient_key,
            arrival_time_key       = EXCLUDED.arrival_time_key,
            diagnosis_key          = EXCLUDED.diagnosis_key,
            department_key         = EXCLUDED.department_key,
            triage_level           = EXCLUDED.triage_level,
            waiting_time_min       = EXCLUDED.waiting_time_min,
            treatment_duration_min = EXCLUDED.treatment_duration_min,
            length_of_stay_min     = EXCLUDED.length_of_stay_min,
            outcome_disposition    = EXCLUDED.outcome_disposition
        """,
        (
            visit_id,
            patient_key,
            time_key,
            diagnosis_key,
            department_key,
            triage_int,
            wait_min,
            treat_min,
            los_min,
            disposition,
            None,
        ),
    )
    return visit_id


def upsert_fact_vitals(cur, row, visit_id: str, patient_key: int, recorded_at: datetime) -> None:
    """Upserts streaming vital signs into fact_er_vitals."""
    cur.execute(
        """
        INSERT INTO fact_er_vitals (
            visit_id, patient_key, recorded_at, heart_rate, resp_rate,
            spo2, systolic_bp, temperature_c, glucose_mgdl, door_to_triage_min
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (visit_id) DO UPDATE SET
            patient_key        = EXCLUDED.patient_key,
            recorded_at        = EXCLUDED.recorded_at,
            heart_rate         = EXCLUDED.heart_rate,
            resp_rate          = EXCLUDED.resp_rate,
            spo2               = EXCLUDED.spo2,
            systolic_bp        = EXCLUDED.systolic_bp,
            temperature_c      = EXCLUDED.temperature_c,
            glucose_mgdl       = EXCLUDED.glucose_mgdl,
            door_to_triage_min = EXCLUDED.door_to_triage_min
        """,
        (
            visit_id,
            patient_key,
            recorded_at,
            row["heart_rate"],
            row["resp_rate"],
            row["spo2"],
            row["systolic_bp"],
            row["temperature_c"],
            row["glucose_mgdl"],
            row["door_to_triage_min"],
        ),
    )


def write_batch_to_dw(batch_df, batch_id: int) -> None:
    """Micro-batch sink: archives to Bronze Parquet (if enabled) and writes to Gold DW."""
    batch_df.cache()
    try:
        rows = batch_df.collect()
        if not rows:
            return

        if SAVE_BRONZE:
            try:
                batch_df.write.mode("append").parquet(BRONZE_STREAM_DIR)
            except Exception as bronze_err:
                print(f"[Batch {batch_id}] Warning: Bronze archive skipped ({bronze_err})")

        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
        )
        saved = 0
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass('public.fact_er_vitals') IS NOT NULL")
                    has_vitals_table = cur.fetchone()[0]
                    for row in rows:
                        if not row["patient_id"]:
                            continue
                        triage_int = parse_triage_level(row["triage_level"])
                        arrival_dt = parse_dt(row["arrival_time"])
                        recorded_at = parse_dt(row["triage_time"]) if row["triage_time"] else arrival_dt

                        patient_key = upsert_dim_patient(cur, row)
                        time_key = get_or_create_dim_time(cur, arrival_dt)
                        diagnosis_key = upsert_dim_diagnosis(cur, row["chief_complaint"])
                        department_key = upsert_dim_department(
                            cur, triage_int, row["chief_complaint"], row["age"]
                        )
                        visit_id = upsert_fact_visit(
                            cur,
                            row,
                            (patient_key, time_key, diagnosis_key, department_key),
                            triage_int,
                        )
                        if has_vitals_table:
                            upsert_fact_vitals(cur, row, visit_id, patient_key, recorded_at)
                        saved += 1
            print(f"[Batch {batch_id}] Saved/updated {saved} ER visits in {PG_DB} ✅")
        finally:
            conn.close()
    finally:
        batch_df.unpersist()


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("ER_Kafka_Streaming_To_DataWarehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .select(
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            from_json(col("value").cast("string"), er_schema).alias("data"),
        )
        .filter(col("data").isNotNull())
        .select(
            "kafka_partition",
            "kafka_offset",
            col("data.visit_id").alias("visit_id"),
            col("data.patient_id").alias("patient_id"),
            col("data").getField("F.name").alias("first_name"),
            col("data").getField("L.name").alias("last_name"),
            col("data.age").alias("age"),
            col("data.gender").alias("gender"),
            col("data.insurance").alias("insurance"),
            col("data.blood_type").alias("blood_type"),
            col("data.Chief_complaint").alias("chief_complaint"),
            col("data.Triage_level").alias("triage_level"),
            col("data.Heart_rate").alias("heart_rate"),
            col("data.Resp_rate").alias("resp_rate"),
            col("data.SpO2").alias("spo2"),
            col("data.Systolic_BP").alias("systolic_bp"),
            col("data.Temperature_C").alias("temperature_c"),
            col("data.Glucose_mgdl").alias("glucose_mgdl"),
            col("data.arrival_time").alias("arrival_time"),
            col("data.Triage_time").alias("triage_time"),
            col("data.door_to_triage_min").alias("door_to_triage_min"),
            col("data.door_to_provider_min").alias("door_to_provider_min"),
            col("data.length_of_stay_min").alias("length_of_stay_min"),
            col("data.Outcome").alias("outcome"),
        )
    )

    print(
        f"Spark Streaming -> PostgreSQL ({PG_DB}) is LIVE "
        f"(trigger={TRIGGER_INTERVAL}, bronze={SAVE_BRONZE}, checkpoint={CHECKPOINT_DIR})..."
    )

    writer = (
        parsed_df.writeStream
        .foreachBatch(write_batch_to_dw)
        .option("checkpointLocation", CHECKPOINT_DIR)
    )
    if TRIGGER_INTERVAL == "availableNow":
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=TRIGGER_INTERVAL).start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
