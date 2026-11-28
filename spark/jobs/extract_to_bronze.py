from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("extract_to_bronze").master("spark://spark-master:7077").getOrCreate()

path = "/opt/data/bronze/"
                    
raw_data = {
    "patients":"patients.csv",
    "diagnosis":"diagnosis.csv",
    "departments":"departments.csv"
            }

for name, file in raw_data.items():

    try:
        print(f"Starting ingestion for {file}...")

        df = spark.read.format("csv") \
            .option("inferSchema", "true") \
            .option("header", "true") \
            .load(path + file)

        print(f"Reading {file} from bronze layer ✅")

        df.write.format("parquet") \
            .mode("overwrite") \
            .save(f"/opt/data/silver/{name}")

        print(f"Ingestion {name} into silver layer ✅")

    except Exception as e:
        print(f"Ingestion failed for {file} ❌")
        print(f"Error: {str(e)}")

        continue

spark.stop()
print("Data ingestion completed in silver layer successfully.✅")