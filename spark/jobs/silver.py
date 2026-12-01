"""
silver.py
====================
Silver pipeline: reads Parquet tables from the Bronze er_operational_db
and implement cleaning & transformation then writes them into /opt/data/silver/<table>/ as Parquet.

Source  : /opt/data/bronze/er_operational_db/<table>/  (Parquet)
Target  : /opt/data/silver/<table>/                    (Parquet, overwrite)

Run from spark-master:
  docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark-jobs/silver.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = (
    SparkSession.builder
    .appName("silver")
    .master("spark://spark-master:7077")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

BRONZE_BASE = "/opt/data/bronze/er_operational_db"

patients_bronze = spark.read.parquet(BRONZE_BASE + "/patients")
departments_bronze = spark.read.parquet(BRONZE_BASE + "/departments")
diagnoses_bronze = spark.read.parquet(BRONZE_BASE + "/diagnoses")
er_visits_bronze = spark.read.parquet(BRONZE_BASE + "/er_visits")

# patients_bronze
try:
    print("=" * 30 + "Patients Silver Transformation" + "=" * 30)
    patients_silver =( 
            patients_bronze.dropDuplicates(subset=["patient_id"])
            .dropna(subset=["patient_id"])
            .withColumn("first_name", trim(col("first_name")))
            .withColumn("last_name", trim(col("last_name")))
            .withColumn("date_of_birth", to_date(col("date_of_birth"),"yyyy-MM-dd"))
            .withColumn("sex",trim(col("sex")))
            .withColumn("sex",replace("sex",lit('F'),lit('Female')))
            .withColumn("sex",replace("sex",lit('M'),lit('Male')))
            .withColumnRenamed("sex","gender")
    )
    patients_silver.write.mode("overwrite").parquet("/opt/data/silver/patients")
    print("=" * 30 + "Patients Silver Transformation✅" + "=" * 30)
except Exception as e:
    print(f"  ❌ patients failed: {e}")
    raise e

# departments_bronze
try:
    print("=" * 30 + "Departments Silver Transformation" + "=" * 30)
    departments_silver = (
        departments_bronze.dropDuplicates()
        .dropna(subset=["department_id"])
        .withColumn("department_name", trim(col("department_name")))
    )
    departments_silver.write.mode("overwrite").parquet("/opt/data/silver/departments")
    print("=" * 30 + "Departments Silver Transformation✅" + "=" * 30)
except Exception as e:
    print(f"  ❌ departments failed: {e}")
    raise e

# diagnoses_bronze
try:   
    print("=" * 30 + "Diagnoses Silver Transformation" + "=" * 30)
    diagnoses_silver = (
        diagnoses_bronze.dropDuplicates()
        .dropna(subset=["diagnosis_id"])
        .withColumnRenamed("icd10_code", "diagnosis_code")
        .withColumn("diagnosis_name", trim(col("diagnosis_name")))
        .withColumn("category", trim(col("category")))
    )
    diagnoses_silver = diagnoses_silver.select(col("diagnosis_id"), col("diagnosis_code"), col("diagnosis_name"), col("category"))
    diagnoses_silver.write.mode("overwrite").parquet("/opt/data/silver/diagnoses")
    print("=" * 30 + "Diagnoses Silver Transformation✅" + "=" * 30)
except Exception as e:
    print(f"  ❌ diagnoses failed: {e}")
    raise e

# er_visits_bronze
try:
    print("=" * 30 + "ER Visits Silver Transformation" + "=" * 30)
    er_visits_silver = (
        er_visits_bronze.dropDuplicates(subset=["visit_id"])
        .dropna(subset=["visit_id", "patient_id", "arrival_time"])
        .withColumn("visit_id", trim(col("visit_id")))
        .withColumn("patient_id", trim(col("patient_id")))
        .withColumn("bed_id", trim(col("bed_id")))
        .withColumn("outcome_disposition", trim(col("outcome_disposition")))
    )
    er_visits_silver.write.mode("overwrite").parquet("/opt/data/silver/er_visits")
    print("=" * 30 + "ER Visits Silver Transformation✅" + "=" * 30)
except Exception as e:
    print(f"  ❌ er_visits failed: {e}")
    raise e




spark.stop()
print("\nData cleansing & transformation completed in silver layer successfully. ✅")
