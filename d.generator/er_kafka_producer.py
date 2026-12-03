"""Local host entrypoint for the ER Kafka Producer (defaults to localhost:9092)."""

import os
from pathlib import Path
import sys

os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

STREAMING_DIR = Path(__file__).resolve().parent.parent / "spark" / "streaming"
sys.path.insert(0, str(STREAMING_DIR))

from er_kafka_producer import main  # noqa: E402

if __name__ == "__main__":
    main()
