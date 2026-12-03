import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_NAME = "er-streaming-data"
CHECKPOINT_DIR = "/tmp/spark-checkpoints/er_streaming_live"

er_schema = StructType([
    StructField("patient_id", StringType(), True),
    StructField("F.name", StringType(), True),
    StructField("L.name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("Chief_complaint", StringType(), True),
    StructField("Triage_level", StringType(), True),
    StructField("Heart_rate", IntegerType(), True),
    StructField("Resp_rate", IntegerType(), True),
    StructField("SpO2", IntegerType(), True),
    StructField("Systolic_BP", IntegerType(), True),
    StructField("Temperature_C", DoubleType(), True),
    StructField("Glucose_mgdl", IntegerType(), True),
    StructField("arrival_time", StringType(), True),
    StructField("Outcome", StringType(), True),
])


def main():
    spark = (
        SparkSession.builder
        .appName("ER_Kafka_Structured_Streaming_Live")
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
        .select(
            "kafka_partition",
            "kafka_offset",
            col("data.patient_id").alias("patient_id"),
            col("data").getField("F.name").alias("first_name"),
            col("data").getField("L.name").alias("last_name"),
            col("data.age").alias("age"),
            col("data.gender").alias("gender"),
            col("data.Chief_complaint").alias("chief_complaint"),
            col("data.Triage_level").alias("triage_level"),
            col("data.Heart_rate").alias("heart_rate"),
            col("data.SpO2").alias("spo2"),
            col("data.Outcome").alias("outcome"),
        )
    )

    print("Spark Streaming is LIVE... Waiting for messages from Kafka (Ctrl+C to stop)")

    query = (
        parsed_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()