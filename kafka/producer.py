import pandas as pd
import json
import time
import sys
from kafka import KafkaProducer
from datetime import datetime

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)


def stream_taxi_data(parquet_file, delay=0.1):
    """
    Read a parquet file and stream records to the 'taxi-trips' Kafka topic.

    Args:
        parquet_file: Path to the yellow taxi parquet file.
        delay: Seconds between messages (0.1 = ~10 messages/sec).
    """
    print(f"Reading {parquet_file}...")
    df = pd.read_parquet(parquet_file)

    records = df.head(1000).to_dict('records')
    print(f"Streaming {len(records)} taxi trips to Kafka topic 'taxi-trips'...")

    for idx, record in enumerate(records):
        for key, value in record.items():
            if pd.isna(value):
                record[key] = None
            elif isinstance(value, (pd.Timestamp, datetime)):
                record[key] = str(value)

        producer.send('taxi-trips', value=record)

        if (idx + 1) % 100 == 0:
            print(f"Sent {idx + 1} messages...")

        time.sleep(delay)

    producer.flush()
    print(f"Finished streaming {len(records)} records!")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python producer.py <path_to_parquet_file>")
        print("Example: python producer.py ~/Downloads/yellow_tripdata_2025-01.parquet")
        sys.exit(1)

    stream_taxi_data(sys.argv[1], delay=0.1)
