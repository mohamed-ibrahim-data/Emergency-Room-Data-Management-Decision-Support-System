"""
gold.py
=======
Gold Layer ETL: reads cleaned Parquet tables from /opt/data/silver/
and loads the Star Schema in PostgreSQL (er_data_warehouse) via Spark JDBC.

Target Star Schema Tables (er_data_warehouse):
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

from itertools import chain
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    create_map,
    current_timestamp,
    date_format,
    dayofmonth,
    dayofweek,
    hour,
    lit,
    month,
    quarter,
    to_date,
    year,
)

spark = (
    SparkSession.builder
    .appName("silver_to_gold")
    .master("spark://spark-master:7077")
    .config("spark.jars", "/opt/spark/jars/postgresql-42.7.15.jar")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SILVER_BASE = "/opt/data/silver"
BRONZE_BASE = "/opt/data/bronze/er_operational_db"

JDBC_URL = "jdbc:postgresql://postgres:5432/er_data_warehouse"
JDBC_PROPS = {
    "user": "er_admin",
    "password": "er_password",
    "driver": "org.postgresql.Driver",
}

ZONE_TO_DEPT = {
    "Acute": "Acute Care",
    "FastTrack": "Fast Track",
    "Observation": "Observation Unit",
    "Resuscitation": "Resuscitation Bay",
    "Trauma": "Trauma Bay",
    "WaitingRoom": "Waiting Room",
}


def append_new_rows(df, table_name, key_cols):
    """Append only rows not already present in the target PostgreSQL table."""
    existing = spark.read.jdbc(JDBC_URL, table_name, properties=JDBC_PROPS).select(*key_cols)
    new_rows = df.join(existing, on=key_cols, how="left_anti")
    count = new_rows.count()
    if count > 0:
        new_rows.write.jdbc(JDBC_URL, table_name, mode="append", properties=JDBC_PROPS)
    print(f"  ✅ {table_name}: {count} new rows inserted")


# 1. Read Silver data
patients_silver = spark.read.parquet(f"{SILVER_BASE}/patients")
departments_silver = spark.read.parquet(f"{SILVER_BASE}/departments")
diagnoses_silver = spark.read.parquet(f"{SILVER_BASE}/diagnoses")
er_visits_silver = spark.read.parquet(f"{SILVER_BASE}/er_visits")
beds_lookup = spark.read.parquet(f"{BRONZE_BASE}/beds")

# 2. Load Dimension Tables
print("=" * 60)
print("Loading Dimension Tables → er_data_warehouse")
print("=" * 60)

# dim_patient
gender_col = "gender" if "gender" in patients_silver.columns else "sex"
dim_patient_df = (
    patients_silver
    .select(
        col("patient_id"),
        col("first_name"),
        col("last_name"),
        col("date_of_birth").cast("date"),
        col(gender_col).alias("gender"),
        col("blood_type"),
        col("insurance"),
        coalesce(col("created_at").cast("timestamp"), current_timestamp()).alias("created_at"),
    )
    .dropDuplicates(["patient_id"])
)
append_new_rows(dim_patient_df, "dim_patient", ["patient_id"])

# dim_department
dim_department_df = (
    departments_silver
    .select("department_id", "department_name", "department_type")
    .dropDuplicates(["department_name"])
)
append_new_rows(dim_department_df, "dim_department", ["department_name"])

# dim_diagnosis
diag_code_col = "diagnosis_code" if "diagnosis_code" in diagnoses_silver.columns else "icd10_code"
dim_diagnosis_df = (
    diagnoses_silver
    .select(
        col("diagnosis_id"),
        col(diag_code_col).alias("diagnosis_code"),
        col("diagnosis_name"),
        col("category"),
    )
    .dropDuplicates(["diagnosis_code"])
)
append_new_rows(dim_diagnosis_df, "dim_diagnosis", ["diagnosis_code"])

# dim_time (distinct arrival timestamps)
dim_time_df = (
    er_visits_silver
    .filter(col("arrival_time").isNotNull())
    .select(col("arrival_time").cast("timestamp").alias("full_datetime"))
    .dropDuplicates(["full_datetime"])
    .withColumn("date", to_date(col("full_datetime")))
    .withColumn("year", year(col("full_datetime")))
    .withColumn("quarter", quarter(col("full_datetime")))
    .withColumn("month", month(col("full_datetime")))
    .withColumn("day", dayofmonth(col("full_datetime")))
    .withColumn("hour", hour(col("full_datetime")))
    .withColumn("day_of_week", date_format(col("full_datetime"), "EEEE"))
    .withColumn("is_weekend", dayofweek(col("full_datetime")).isin(1, 7))
)
append_new_rows(dim_time_df, "dim_time", ["full_datetime"])

# 3. Read back generated surrogate keys
dim_patient_keys = spark.read.jdbc(JDBC_URL, "dim_patient", properties=JDBC_PROPS).select("patient_key", "patient_id")
dim_department_keys = spark.read.jdbc(JDBC_URL, "dim_department", properties=JDBC_PROPS).select("department_key", "department_id", "department_name")
dim_diagnosis_keys = spark.read.jdbc(JDBC_URL, "dim_diagnosis", properties=JDBC_PROPS).select("diagnosis_key", "diagnosis_id")
dim_time_keys = (
    spark.read.jdbc(JDBC_URL, "dim_time", properties=JDBC_PROPS)
    .select("time_key", "full_datetime")
    .dropDuplicates(["full_datetime"])
)

# Resolve bed_id → department_key via beds.department_id or ed_zone mapping
zone_map_expr = create_map([lit(x) for x in chain(*ZONE_TO_DEPT.items())])
bed_to_dept = (
    beds_lookup.alias("b")
    .withColumn("zone_dept_name", zone_map_expr[col("b.ed_zone")])
    .join(dim_department_keys.alias("d_id"), col("b.department_id") == col("d_id.department_id"), how="left")
    .join(dim_department_keys.alias("d_zone"), col("zone_dept_name") == col("d_zone.department_name"), how="left")
    .select(
        col("b.bed_id"),
        coalesce(col("d_id.department_key"), col("d_zone.department_key")).alias("department_key"),
    )
    .dropDuplicates(["bed_id"])
)

# 4. Build & Load fact_er_visit
print("\nLoading Fact Table → fact_er_visit")
satisfaction_expr = (
    col("v.satisfaction_score").cast("decimal(3,1)")
    if "satisfaction_score" in er_visits_silver.columns
    else lit(None).cast("decimal(3,1)")
)
fact_er_visit_df = (
    er_visits_silver.alias("v")
    .join(bed_to_dept.alias("bd"), on="bed_id", how="left")
    .join(dim_patient_keys.alias("dp"), on="patient_id", how="left")
    .join(dim_time_keys.alias("dt"), col("v.arrival_time") == col("dt.full_datetime"), how="left")
    .join(dim_diagnosis_keys.alias("dd"), on="diagnosis_id", how="left")
    .select(
        col("v.visit_id"),
        col("dp.patient_key"),
        col("dt.time_key").alias("arrival_time_key"),
        col("dd.diagnosis_key"),
        col("bd.department_key"),
        col("v.triage_acuity_esi").cast("int").alias("triage_level"),
        col("v.waiting_time_min").cast("int").alias("wait_time_minutes"),
        col("v.treatment_duration_min").cast("int").alias("treatment_duration_minutes"),
        col("v.length_of_stay_min").cast("int").alias("total_los_minutes"),
        col("v.outcome_disposition").alias("disposition"),
        satisfaction_expr.alias("satisfaction_score"),
        lit("batch").alias("source_system"),
    )
    .dropDuplicates(["visit_id"])
)
append_new_rows(fact_er_visit_df, "fact_er_visit", ["visit_id"])

spark.stop()
print("\n✅ Gold layer load into er_data_warehouse completed successfully!")
