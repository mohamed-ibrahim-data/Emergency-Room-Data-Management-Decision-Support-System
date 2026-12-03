import json
import os

from kafka import KafkaConsumer

TOPIC_NAME = "er-streaming-data"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        group_id="er-test-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=10000,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"Listening on topic '{TOPIC_NAME}'...")
    count = 0
    try:
        for msg in consumer:
            count += 1
            data = msg.value
            print(
                f"[{count}] partition={msg.partition}, offset={msg.offset}, key={msg.key} | "
                f"{data.get('F.name')} {data.get('L.name')} | "
                f"{data.get('Triage_level')} | {data.get('Chief_complaint')} | {data.get('Outcome')}"
            )
    finally:
        consumer.close()
        print(f"Done! Total messages read: {count}")


if __name__ == "__main__":
    main()