"""
extract_operational_db_to_bronze.py
=====================================
Extracts all tables from er_operational_db via Spark JDBC
into Parquet files at /opt/data/bronze/er_operational_db/<table>/

This replaces the raw CSV-based bronze layer with structured
database extracts as the new Bronze source for the Silver pipeline.

Run from spark-master:
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --jars /opt/spark/jars/postgresql-42.7.15.jar \
    /opt/spark-jobs/extract_operational_db_to_bronze.py
"""

from pyspark.sql import SparkSession

JDBC_URL = "jdbc:postgresql://postgres:5432/er_operational_db"
JDBC_PROPS = {
    "user":     "er_admin",
    "password": "er_password",
    "driver":   "org.postgresql.Driver"
}

BRONZE_BASE = "/opt/data/bronze/er_operational_db"

# Tables to extract — er_visits last (depends on FK master tables)
TABLES = [
    "departments",
    "patients",
    "diagnoses",
    "beds",
    "staff",
    "er_visits",
]

def main():
    spark = (
        SparkSession.builder
        .appName("extract_operational_db_to_bronze")
        .master("spark://spark-master:7077")
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.15.jar")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Extracting er_operational_db → Bronze Parquet")
    print("=" * 60)

    for table in TABLES:
        try:
            print(f"\nExtracting table: {table} ...")
            df = spark.read.jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)
            count = df.count()
            out_path = f"{BRONZE_BASE}/{table}"
            df.write.format("parquet").mode("overwrite").save(out_path)
            print(f"  ✅ {table}: {count} rows → {out_path}")
        except Exception as e:
            print(f"  ❌ {table} failed: {e}")

    spark.stop()
    print("\n✅ Bronze extraction from er_operational_db complete!")

if __name__ == "__main__":
    main()
