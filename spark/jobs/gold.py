"""
gold.py
=======
Gold Layer ETL pipeline: reads cleaned Parquet tables from the Silver layer
(/opt/data/silver/<table>/) and loads the Star Schema in PostgreSQL
(er_data_warehouse) using idempotent UPSERTs.

Source  : /opt/data/silver/{patients,departments,diagnoses,er_visits}/
Target  : PostgreSQL er_data_warehouse
            - dim_patient
            - dim_department
            - dim_diagnosis
            - dim_time
            - fact_er_visit

Run from spark-master:
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --jars /opt/spark/jars/postgresql-42.7.15.jar \
    /opt/spark-jobs/gold.py
"""

import os
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ── Configuration ─────────────────────────────────────────────────────────────
SILVER_BASE = os.getenv("SILVER_BASE", "/opt/data/silver")

PG_CONFIG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB", "er_data_warehouse"),
    user=os.getenv("POSTGRES_USER", "er_admin"),
    password=os.getenv("POSTGRES_PASSWORD", "er_password"),
)

# Maps beds.ed_zone to dim_department.department_name when beds.department_id is NULL
ED_ZONE_TO_DEPARTMENT = {
    "Acute": "Acute Care",
    "FastTrack": "Fast Track",
    "Observation": "Observation Unit",
    "Resuscitation": "Resuscitation Bay",
    "Trauma": "Trauma Bay",
    "WaitingRoom": "Waiting Room",
}


# ── Helpers ───────────────────────────────────────────────────────────────────
def first_existing_col(df, candidates):
    """Return the first column name from candidates present in df, or None."""
    for name in candidates:
        if name in df.columns:
            return name
    return None


def trunc_str(value, max_len):
    """Strip string and truncate to max_len; return None for empty values."""
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned[:max_len] if cleaned else None


def load_dim_patient(spark, cur):
    """Upsert Silver patients into dim_patient and return {patient_id: patient_key}."""
    print("\nLoading dim_patient ...")
    df = spark.read.parquet(f"{SILVER_BASE}/patients")

    gender_col = first_existing_col(df, ["gender", "sex"])
    gender_expr = (
        F.when(F.upper(F.trim(F.col(gender_col))) == "M", F.lit("Male"))
        .when(F.upper(F.trim(F.col(gender_col))) == "F", F.lit("Female"))
        .otherwise(F.trim(F.col(gender_col)))
        if gender_col
        else F.lit(None).cast("string")
    )

    df_clean = (
        df.filter(F.col("patient_id").isNotNull())
        .withColumn("patient_id", F.trim(F.col("patient_id")))
        .dropDuplicates(["patient_id"])
        .select(
            F.col("patient_id"),
            F.trim(F.col("first_name")).alias("first_name"),
            F.trim(F.col("last_name")).alias("last_name"),
            F.col("date_of_birth").cast("date").alias("date_of_birth"),
            gender_expr.alias("gender"),
            F.trim(F.col("blood_type")).alias("blood_type"),
            F.trim(F.col("insurance")).alias("insurance"),
            (
                F.coalesce(F.col("created_at").cast("timestamp"), F.current_timestamp())
                if "created_at" in df.columns
                else F.current_timestamp()
            ).alias("created_at"),
        )
    )

    rows = [
        (
            r.patient_id[:50],
            trunc_str(r.first_name, 100),
            trunc_str(r.last_name, 100),
            r.date_of_birth,
            trunc_str(r.gender, 20),
            trunc_str(r.blood_type, 10),
            trunc_str(r.insurance, 100),
            r.created_at,
        )
        for r in df_clean.collect()
    ]

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO dim_patient (
                patient_id, first_name, last_name, date_of_birth,
                gender, blood_type, insurance, created_at
            )
            VALUES %s
            ON CONFLICT (patient_id) DO UPDATE SET
                first_name    = EXCLUDED.first_name,
                last_name     = EXCLUDED.last_name,
                date_of_birth = EXCLUDED.date_of_birth,
                gender        = EXCLUDED.gender,
                blood_type    = EXCLUDED.blood_type,
                insurance     = EXCLUDED.insurance
            """,
            rows,
            page_size=1000,
        )

    cur.execute("SELECT patient_id, patient_key FROM dim_patient")
    patient_map = {pid: key for pid, key in cur.fetchall()}
    print(f"  -> {len(rows)} upserted, {len(patient_map)} total in dim_patient")
    return patient_map


def load_dim_department(spark, cur):
    """Upsert Silver departments into dim_department and return lookups."""
    print("\nLoading dim_department ...")
    df = spark.read.parquet(f"{SILVER_BASE}/departments")

    df_clean = (
        df.filter(F.col("department_name").isNotNull())
        .withColumn("department_name", F.trim(F.col("department_name")))
        .withColumn("department_type", F.trim(F.col("department_type")))
        .dropDuplicates(["department_name"])
    )

    dept_id_to_name = {}
    rows = []
    for r in df_clean.collect():
        name = trunc_str(r.department_name, 100)
        if not name:
            continue
        if "department_id" in df_clean.columns and r.department_id is not None:
            dept_id_to_name[int(r.department_id)] = name
        rows.append((name, trunc_str(r.department_type, 50)))

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO dim_department (department_name, department_type)
            VALUES %s
            ON CONFLICT (department_name) DO UPDATE SET
                department_type = EXCLUDED.department_type
            """,
            rows,
            page_size=500,
        )

    cur.execute("SELECT department_name, department_key FROM dim_department")
    dept_key_map = {name: key for name, key in cur.fetchall()}
    print(f"  -> {len(rows)} upserted, {len(dept_key_map)} total in dim_department")
    return dept_key_map, dept_id_to_name


def load_dim_diagnosis(spark, cur):
    """Upsert Silver diagnoses into dim_diagnosis and return lookups."""
    print("\nLoading dim_diagnosis ...")
    df = spark.read.parquet(f"{SILVER_BASE}/diagnoses")

    code_col = first_existing_col(
        df, ["diagnosis_code", "icd10_code", "icd_code", "primary_diagnosis_icd10"]
    )
    if not code_col:
        raise ValueError(
            f"No diagnosis code column found in {SILVER_BASE}/diagnoses: {df.columns}"
        )

    df_clean = (
        df.filter(F.col(code_col).isNotNull())
        .withColumn("diagnosis_code", F.trim(F.col(code_col)))
        .withColumn("diagnosis_name", F.trim(F.col("diagnosis_name")))
        .withColumn("category", F.trim(F.col("category")))
        .dropDuplicates(["diagnosis_code"])
    )

    diag_id_to_code = {}
    rows = []
    for r in df_clean.collect():
        code = trunc_str(r.diagnosis_code, 20)
        if not code:
            continue
        if "diagnosis_id" in df_clean.columns and r.diagnosis_id is not None:
            diag_id_to_code[int(r.diagnosis_id)] = code
        rows.append(
            (
                code,
                trunc_str(r.diagnosis_name, 255),
                trunc_str(r.category, 100),
            )
        )

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO dim_diagnosis (diagnosis_code, diagnosis_name, category)
            VALUES %s
            ON CONFLICT (diagnosis_code) DO UPDATE SET
                diagnosis_name = EXCLUDED.diagnosis_name,
                category       = EXCLUDED.category
            """,
            rows,
            page_size=500,
        )

    cur.execute("SELECT diagnosis_code, diagnosis_key FROM dim_diagnosis")
    diag_key_map = {code: key for code, key in cur.fetchall()}
    print(f"  -> {len(rows)} upserted, {len(diag_key_map)} total in dim_diagnosis")
    return diag_key_map, diag_id_to_code


def load_dim_time(cur, er_visits_df):
    """Insert distinct arrival_time records into dim_time and return {ts_str: time_key}."""
    print("\nLoading dim_time ...")
    cur.execute("SELECT full_datetime, time_key FROM dim_time")
    existing_time_map = {
        dt.strftime("%Y-%m-%d %H:%M:%S"): key for dt, key in cur.fetchall()
    }

    # Standard calendar weekend: Saturday (7) and Sunday (1) in Spark dayofweek()
    time_df = (
        er_visits_df.filter(F.col("arrival_time").isNotNull())
        .select(F.col("arrival_time").cast("timestamp").alias("full_datetime"))
        .dropDuplicates(["full_datetime"])
        .withColumn("ts_str", F.date_format(F.col("full_datetime"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("date", F.to_date(F.col("full_datetime")))
        .withColumn("year", F.year(F.col("full_datetime")))
        .withColumn("quarter", F.quarter(F.col("full_datetime")))
        .withColumn("month", F.month(F.col("full_datetime")))
        .withColumn("day", F.dayofmonth(F.col("full_datetime")))
        .withColumn("hour", F.hour(F.col("full_datetime")))
        .withColumn("day_of_week", F.date_format(F.col("full_datetime"), "EEEE"))
        .withColumn("is_weekend", F.dayofweek(F.col("full_datetime")).isin(1, 7))
    )

    new_rows = [
        (
            r.full_datetime,
            r.date,
            int(r.year),
            int(r.quarter),
            int(r.month),
            int(r.day),
            int(r.hour),
            trunc_str(r.day_of_week, 15),
            bool(r.is_weekend),
        )
        for r in time_df.collect()
        if r.ts_str not in existing_time_map
    ]

    if new_rows:
        execute_values(
            cur,
            """
            INSERT INTO dim_time (
                full_datetime, date, year, quarter, month,
                day, hour, day_of_week, is_weekend
            )
            VALUES %s
            """,
            new_rows,
            page_size=1000,
        )

    cur.execute("SELECT full_datetime, time_key FROM dim_time")
    time_map = {dt.strftime("%Y-%m-%d %H:%M:%S"): key for dt, key in cur.fetchall()}
    print(f"  -> {len(new_rows)} inserted, {len(time_map)} total in dim_time")
    return time_map


def build_bed_department_map(spark, dept_id_to_name, dept_key_map):
    """Resolve {bed_id: department_key} from Silver beds via department_id or ed_zone."""
    beds_df = spark.read.parquet(f"{SILVER_BASE}/beds")
    bed_dept_map = {}

    has_dept_id = "department_id" in beds_df.columns
    has_ed_zone = "ed_zone" in beds_df.columns

    for r in beds_df.filter(F.col("bed_id").isNotNull()).collect():
        bed_id = str(r.bed_id).strip()
        dept_name = None

        if has_dept_id and r.department_id is not None:
            dept_name = dept_id_to_name.get(int(r.department_id))
        if dept_name is None and has_ed_zone and r.ed_zone is not None:
            dept_name = ED_ZONE_TO_DEPARTMENT.get(str(r.ed_zone).strip())

        if dept_name and dept_name in dept_key_map:
            bed_dept_map[bed_id] = dept_key_map[dept_name]

    return bed_dept_map


def load_fact_er_visit(
    er_visits_df,
    patient_map,
    time_map,
    diag_key_map,
    diag_id_to_code,
    bed_dept_map,
    cur,
):
    """Resolve surrogate keys and upsert Silver er_visits into fact_er_visit."""
    print("\nLoading fact_er_visit ...")

    triage_col = first_existing_col(er_visits_df, ["triage_level", "triage_acuity_esi"])
    wait_col = first_existing_col(er_visits_df, ["wait_time_minutes", "waiting_time_min"])
    treat_col = first_existing_col(
        er_visits_df, ["treatment_duration_minutes", "treatment_duration_min"]
    )
    los_col = first_existing_col(er_visits_df, ["total_los_minutes", "length_of_stay_min"])
    disp_col = first_existing_col(er_visits_df, ["disposition", "outcome_disposition"])
    diag_code_col = first_existing_col(
        er_visits_df, ["diagnosis_code", "icd10_code", "icd_code"]
    )

    def duration_expr(existing_col, start_col, end_col):
        if existing_col:
            raw = F.col(existing_col).cast("int")
        elif start_col in er_visits_df.columns and end_col in er_visits_df.columns:
            raw = (
                (F.unix_timestamp(F.col(end_col)) - F.unix_timestamp(F.col(start_col))) / 60
            ).cast("int")
        else:
            return F.lit(None).cast("int")
        return F.when(raw >= 0, raw).otherwise(F.lit(None).cast("int"))

    df_clean = (
        er_visits_df.filter(F.col("visit_id").isNotNull())
        .withColumn("visit_id", F.trim(F.col("visit_id")))
        .dropDuplicates(["visit_id"])
        .select(
            F.col("visit_id"),
            F.trim(F.col("patient_id")).alias("patient_id"),
            F.date_format(F.col("arrival_time").cast("timestamp"), "yyyy-MM-dd HH:mm:ss").alias(
                "arrival_ts_str"
            ),
            (
                F.col("diagnosis_id").cast("int")
                if "diagnosis_id" in er_visits_df.columns
                else F.lit(None).cast("int")
            ).alias("diagnosis_id"),
            (
                F.trim(F.col(diag_code_col))
                if diag_code_col
                else F.lit(None).cast("string")
            ).alias("diagnosis_code"),
            (
                F.trim(F.col("bed_id"))
                if "bed_id" in er_visits_df.columns
                else F.lit(None).cast("string")
            ).alias("bed_id"),
            (
                F.when(F.col(triage_col).between(1, 5), F.col(triage_col).cast("int"))
                if triage_col
                else F.lit(None).cast("int")
            ).alias("triage_level"),
            duration_expr(wait_col, "arrival_time", "treatment_start").alias("wait_time_minutes"),
            duration_expr(treat_col, "treatment_start", "treatment_end").alias(
                "treatment_duration_minutes"
            ),
            duration_expr(los_col, "arrival_time", "discharge_time").alias("total_los_minutes"),
            (
                F.trim(F.col(disp_col)) if disp_col else F.lit(None).cast("string")
            ).alias("disposition"),
            (
                F.when(
                    F.col("satisfaction_score").between(1, 5),
                    F.col("satisfaction_score").cast("decimal(3,1)"),
                )
                if "satisfaction_score" in er_visits_df.columns
                else F.lit(None).cast("decimal(3,1)")
            ).alias("satisfaction_score"),
        )
    )

    rows = []
    for r in df_clean.collect():
        diag_code = r.diagnosis_code
        if not diag_code and r.diagnosis_id is not None:
            diag_code = diag_id_to_code.get(r.diagnosis_id)

        score = Decimal(str(r.satisfaction_score)) if r.satisfaction_score is not None else None

        rows.append(
            (
                r.visit_id[:50],
                patient_map.get(r.patient_id),
                time_map.get(r.arrival_ts_str) if r.arrival_ts_str else None,
                diag_key_map.get(diag_code) if diag_code else None,
                bed_dept_map.get(r.bed_id) if r.bed_id else None,
                r.triage_level,
                r.wait_time_minutes,
                r.treatment_duration_minutes,
                r.total_los_minutes,
                trunc_str(r.disposition, 50),
                score,
            )
        )

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO fact_er_visit (
                visit_id, patient_key, arrival_time_key, diagnosis_key,
                department_key, triage_level, wait_time_minutes,
                treatment_duration_minutes, total_los_minutes,
                disposition, satisfaction_score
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
                satisfaction_score         = EXCLUDED.satisfaction_score
            """,
            rows,
            page_size=1000,
        )

    cur.execute("SELECT COUNT(*) FROM fact_er_visit")
    total_facts = cur.fetchone()[0]
    print(f"  -> {len(rows)} upserted, {total_facts} total in fact_er_visit")


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    spark = (
        SparkSession.builder
        .appName("silver_to_gold_er_data_warehouse")
        .master("spark://spark-master:7077")
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.15.jar")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Silver Layer → Gold Data Warehouse (er_data_warehouse)")
    print("=" * 60)

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        er_visits_df = spark.read.parquet(f"{SILVER_BASE}/er_visits")

        patient_map = load_dim_patient(spark, cur)
        dept_key_map, dept_id_to_name = load_dim_department(spark, cur)
        diag_key_map, diag_id_to_code = load_dim_diagnosis(spark, cur)
        time_map = load_dim_time(cur, er_visits_df)
        bed_dept_map = build_bed_department_map(spark, dept_id_to_name, dept_key_map)

        load_fact_er_visit(
            er_visits_df=er_visits_df,
            patient_map=patient_map,
            time_map=time_map,
            diag_key_map=diag_key_map,
            diag_id_to_code=diag_id_to_code,
            bed_dept_map=bed_dept_map,
            cur=cur,
        )

        conn.commit()
        print("\n✅ Gold layer load into er_data_warehouse completed successfully!")
    except Exception as e:
        conn.rollback()
        print(f"\n❌ Gold layer load failed: {e}")
        raise
    finally:
        cur.close()
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
