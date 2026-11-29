"""
bronze_to_silver.py
====================
Silver pipeline: reads Parquet tables from the Bronze er_operational_db
extract and writes them into /opt/data/silver/<table>/ as Parquet.

Source  : /opt/data/bronze/er_operational_db/<table>/  (Parquet)
Target  : /opt/data/silver/<table>/                     (Parquet, overwrite)

Tables  : departments, patients, diagnoses, beds, staff, er_visits

Run from spark-master:
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark-jobs/bronze_to_silver.py
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("extract_to_bronze")
    .master("spark://spark-master:7077")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

BRONZE_BASE = "/opt/data/bronze/er_operational_db"
SILVER_BASE = "/opt/data/silver"

TABLES = ["departments", "patients", "diagnoses", "beds", "staff", "er_visits"]

print("=" * 60)
print("Bronze → Silver pipeline (er_operational_db)")
print("=" * 60)

for table in TABLES:
    try:
        print(f"\nProcessing: {table} ...")
        df = spark.read.parquet(f"{BRONZE_BASE}/{table}")
        count = df.count()
        df.write.format("parquet").mode("overwrite").save(f"{SILVER_BASE}/{table}")
        print(f"  ✅ {table}: {count} rows → {SILVER_BASE}/{table}")
    except Exception as e:
        print(f"  ❌ {table} failed: {e}")

spark.stop()
print("\nData ingestion completed in silver layer successfully. ✅")
