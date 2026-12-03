"""
silver_to_gold.py
==================
Gold pipeline: reads cleaned Parquet tables from /opt/data/silver/
(`departments`, `patients`, `diagnoses`, `beds`, `er_visits`) via Spark,
transforms them to match the Star Schema, and batch-upserts them into
PostgreSQL (`er_data_warehouse`: dim_patient, dim_time, dim_diagnosis,
dim_department, fact_er_visit).

Run from spark-master:
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark-jobs/silver_to_gold.py
"""

from datetime import datetime
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_trunc, when

SILVER_BASE = os.getenv("SILVER_BASE", "/opt/data/silver")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "er_data_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "er_admin")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "er_password")

# Maps beds.ed_zone to canonical departments in dataset/departments.csv
ED_ZONE_TO_DEPARTMENT = {
    "Acute": ("Acute Care", "Acute Treatment"),
    "FastTrack": ("Fast Track", "Acute Treatment"),
    "Observation": ("Observation Unit", "Observation & Disposition"),
    "Resuscitation": ("Resuscitation Bay", "Critical Care"),
    "Trauma": ("Trauma Bay", "Critical Care"),
    "WaitingRoom": ("Waiting Room", "Arrival & Intake"),
}


def resolve_department_name(ed_zone: str | None, triage_esi: int | None) -> str:
    """Resolves a visit's ED zone (or triage level fallback) to a department_name."""
    if ed_zone and ed_zone in ED_ZONE_TO_DEPARTMENT:
        return ED_ZONE_TO_DEPARTMENT[ed_zone][0]
    if triage_esi == 1:
        return "Resuscitation Bay"
    if triage_esi in (2, 3):
        return "Acute Care"
    return "Fast Track"


def upsert_departments(cur, departments_rows) -> dict[str, int]:
    """Upserts departments from Silver + zone defaults and returns name -> key map."""
    dept_records = {(r["department_name"], r["department_type"]) for r in departments_rows}
    dept_records.update(ED_ZONE_TO_DEPARTMENT.values())

    execute_values(
        cur,
        """
        INSERT INTO dim_department (department_name, department_type)
        VALUES %s
        ON CONFLICT (department_name) DO UPDATE SET
            department_type = EXCLUDED.department_type
        """,
        list(dept_records),
    )
    cur.execute("SELECT department_name, department_key FROM dim_department")
    return dict(cur.fetchall())


def upsert_patients(cur, patients_rows) -> dict[str, int]:
    """Upserts Silver patients into dim_patient and returns patient_id -> key map."""
    records = [
        (
            r["patient_id"],
            r["first_name"],
            r["last_name"],
            r["date_of_birth"],
            r["gender"],
            r["blood_type"],
            r["insurance"] or "Unknown",
        )
        for r in patients_rows
    ]
    execute_values(
        cur,
        """
        INSERT INTO dim_patient (
            patient_id, first_name, last_name, date_of_birth, gender, blood_type, insurance
        )
        VALUES %s
        ON CONFLICT (patient_id) DO UPDATE SET
            first_name    = COALESCE(EXCLUDED.first_name, dim_patient.first_name),
            last_name     = COALESCE(EXCLUDED.last_name, dim_patient.last_name),
            date_of_birth = COALESCE(EXCLUDED.date_of_birth, dim_patient.date_of_birth),
            gender        = COALESCE(EXCLUDED.gender, dim_patient.gender),
            blood_type    = COALESCE(EXCLUDED.blood_type, dim_patient.blood_type),
            insurance     = COALESCE(EXCLUDED.insurance, dim_patient.insurance)
        """,
        records,
        page_size=1000,
    )
    cur.execute("SELECT patient_id, patient_key FROM dim_patient")
    return dict(cur.fetchall())


def upsert_diagnoses(cur, diagnoses_rows) -> dict[int, int]:
    """Upserts Silver diagnoses and returns operational diagnosis_id -> diagnosis_key map."""
    records = [
        (r["icd10_code"], r["diagnosis_name"], r["category"])
        for r in diagnoses_rows
        if r["icd10_code"]
    ]
    execute_values(
        cur,
        """
        INSERT INTO dim_diagnosis (diagnosis_code, diagnosis_name, category)
        VALUES %s
        ON CONFLICT (diagnosis_code) DO UPDATE SET
            diagnosis_name = EXCLUDED.diagnosis_name,
            category       = EXCLUDED.category
        """,
        records,
    )
    cur.execute("SELECT diagnosis_code, diagnosis_key FROM dim_diagnosis")
    code_to_key = dict(cur.fetchall())
    return {
        r["diagnosis_id"]: code_to_key[r["icd10_code"]]
        for r in diagnoses_rows
        if r["icd10_code"] in code_to_key
    }


def upsert_times(cur, arrival_datetimes: list[datetime]) -> dict[datetime, int]:
    """Upserts distinct minute-level arrival timestamps into dim_time."""
    records = []
    for dt in arrival_datetimes:
        quarter = (dt.month - 1) // 3 + 1
        day_of_week = dt.strftime("%A")
        is_weekend = day_of_week in ("Friday", "Saturday")
        records.append((
            dt, dt.date(), dt.year, quarter, dt.month, dt.day, dt.hour, day_of_week, is_weekend
        ))

    execute_values(
        cur,
        """
        INSERT INTO dim_time (
            full_datetime, date, year, quarter, month, day, hour, day_of_week, is_weekend
        )
        VALUES %s
        ON CONFLICT (full_datetime) DO NOTHING
        """,
        records,
        page_size=1000,
    )
    cur.execute("SELECT full_datetime, time_key FROM dim_time")
    return dict(cur.fetchall())


def upsert_fact_visits(
    cur,
    visits_rows,
    patient_map: dict[str, int],
    time_map: dict[datetime, int],
    diag_map: dict[int, int],
    dept_map: dict[str, int],
) -> int:
    """Batch-upserts Silver ER visits into fact_er_visit with source_system='batch'."""
    records = []
    for r in visits_rows:
        arrival_min = r["arrival_minute"]
        dept_name = resolve_department_name(r["ed_zone"], r["triage_acuity_esi"])
        wait_min = max(0, r["waiting_time_min"]) if r["waiting_time_min"] is not None else None
        treat_min = max(0, r["treatment_duration_min"]) if r["treatment_duration_min"] is not None else None
        los_min = max(0, r["length_of_stay_min"]) if r["length_of_stay_min"] is not None else None
        disposition = (r["outcome_disposition"] or "Unknown")[:50]

        records.append((
            r["visit_id"],
            patient_map.get(r["patient_id"]),
            time_map.get(arrival_min) if arrival_min else None,
            diag_map.get(r["diagnosis_id"]) if r["diagnosis_id"] is not None else None,
            dept_map.get(dept_name),
            r["triage_acuity_esi"],
            wait_min,
            treat_min,
            los_min,
            disposition,
            None,
            "batch",
        ))

    execute_values(
        cur,
        """
        INSERT INTO fact_er_visit (
            visit_id, patient_key, arrival_time_key, diagnosis_key, department_key,
            triage_level, wait_time_minutes, treatment_duration_minutes, total_los_minutes,
            disposition, satisfaction_score, source_system
        )
        VALUES %s
        ON CONFLICT (visit_id) DO UPDATE SET
            patient_key                = EXCLUDED.patient_key,
            arrival_time_key           = EXCLUDED.arrival_time_key,
            diagnosis_key              = EXCLUDED.diagnosis_key,
            department_key             = EXCLUDED.department_key,
            triage_level               = EXCLUDED.triage_level,
            wait_time_minutes          = EXCLUDED.wait_time_minutes,
            treatment_duration_minutes = EXCLUDED.treatment_duration_minutes,
            total_los_minutes          = EXCLUDED.total_los_minutes,
            disposition                = EXCLUDED.disposition,
            source_system              = 'batch'
        """,
        records,
        page_size=1000,
    )
    return len(records)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("ER_Silver_To_Gold_DataWarehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Silver -> Gold Star Schema Loader (er_data_warehouse)")
    print("=" * 60)

    departments_df = spark.read.parquet(f"{SILVER_BASE}/departments")
    patients_raw = spark.read.parquet(f"{SILVER_BASE}/patients")
    gender_col = "gender" if "gender" in patients_raw.columns else "sex"
    patients_df = (
        patients_raw
        .withColumn(
            "gender",
            when(col(gender_col) == "M", "Male")
            .when(col(gender_col) == "F", "Female")
            .otherwise(col(gender_col)),
        )
        .select(
            "patient_id", "first_name", "last_name", "date_of_birth",
            "gender", "blood_type", "insurance",
        )
    )
    diagnoses_raw = spark.read.parquet(f"{SILVER_BASE}/diagnoses")
    diag_code_col = "diagnosis_code" if "diagnosis_code" in diagnoses_raw.columns else "icd10_code"
    diagnoses_df = diagnoses_raw.select(
        col("diagnosis_id"),
        col(diag_code_col).alias("icd10_code"),
        col("diagnosis_name"),
        col("category"),
    )
    beds_path = f"{SILVER_BASE}/beds" if os.path.exists(f"{SILVER_BASE}/beds") else "/opt/data/bronze/er_operational_db/beds"
    beds_df = spark.read.parquet(beds_path).select("bed_id", "ed_zone")
    visits_df = (
        spark.read.parquet(f"{SILVER_BASE}/er_visits")
        .join(beds_df, on="bed_id", how="left")
        .withColumn("arrival_minute", date_trunc("minute", col("arrival_time")))
        .select(
            "visit_id", "patient_id", "diagnosis_id", "ed_zone",
            "triage_acuity_esi", "arrival_minute", "waiting_time_min",
            "treatment_duration_min", "length_of_stay_min", "outcome_disposition",
        )
    )

    departments_rows = departments_df.collect()
    patients_rows = patients_df.collect()
    diagnoses_rows = diagnoses_df.collect()
    distinct_times = [
        r["arrival_minute"]
        for r in visits_df.select("arrival_minute").distinct().collect()
        if r["arrival_minute"] is not None
    ]
    visits_rows = visits_df.collect()
    spark.stop()

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD
    )
    try:
        with conn:
            with conn.cursor() as cur:
                dept_map = upsert_departments(cur, departments_rows)
                patient_map = upsert_patients(cur, patients_rows)
                diag_map = upsert_diagnoses(cur, diagnoses_rows)
                time_map = upsert_times(cur, distinct_times)
                loaded = upsert_fact_visits(
                    cur, visits_rows, patient_map, time_map, diag_map, dept_map
                )
        print(f"  dim_department : {len(dept_map)} rows")
        print(f"  dim_patient    : {len(patient_map)} rows")
        print(f"  dim_diagnosis  : {len(diag_map)} mapped diagnoses")
        print(f"  dim_time       : {len(time_map)} timestamps")
        print(f"  fact_er_visit  : {loaded} batch visits upserted into {PG_DB} ✅")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
