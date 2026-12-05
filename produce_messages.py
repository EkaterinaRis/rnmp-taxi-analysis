import argparse
import json
import time
from datetime import timezone
import pandas as pd
from kafka import KafkaProducer

def event_timestamp(value):
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(timezone.utc)
    else:
        timestamp = timestamp.tz_convert(timezone.utc)
    return int(timestamp.timestamp() * 1000)

def make_record(row):
    record = {}
    for key, value in row.items():
        if isinstance(value, pd.Timestamp):
            record[key] = value.isoformat()
        elif pd.isna(value):
            record[key] = None
        elif hasattr(value, "item"):
            record[key] = value.item()
        else:
            record[key] = value

    record["timestamp"] = event_timestamp(row["tpep_pickup_datetime"])
    return record

def reordered(batch):
    if len(batch) > 1:
        return batch[1:] + batch[:1]
    return batch

def send_batch(producer, batch, topic, speedup, late_delay, latest_event_timestamp):
    for record in reordered(batch):
        timestamp = record["timestamp"]
        if latest_event_timestamp is None:
            latest_event_timestamp = timestamp
        elif timestamp < latest_event_timestamp:
            time.sleep(late_delay)
        else:
            time.sleep((timestamp - latest_event_timestamp) / 1000 / speedup)
            latest_event_timestamp = timestamp

        location_id = record["PULocationID"]
        if location_id is None:
            raise ValueError("A ride has no PULocationID to use as its Kafka key")
        producer.send(
            topic=topic,
            key=str(int(location_id)).encode("utf-8"),
            value=json.dumps(record, allow_nan=False).encode("utf-8"),
        )
    return latest_event_timestamp


def main():
    parser = argparse.ArgumentParser(description="Replay taxi trips to Kafka.")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="rides")
    parser.add_argument("--speedup", type=float, default=60,
                        help="Event-time playback multiplier (60 means 1 hour/minute).")
    parser.add_argument("--reorder-buffer", type=int, default=20,
                        help="Records per batch; the earliest record is sent last.")
    parser.add_argument("--late-delay", type=float, default=0.25,
                        help="Extra processing-time delay in seconds for each late record.")
    args = parser.parse_args()

    if args.speedup <= 0:
        parser.error("--speedup must be greater than zero")
    if args.reorder_buffer < 2:
        parser.error("--reorder-buffer must be at least 2")
    if args.late_delay < 0:
        parser.error("--late-delay cannot be negative")

    df = pd.read_parquet("yellow_tripdata_2026-09.parquet")
    df = df.sort_values("tpep_pickup_datetime", kind="stable")
    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    batch = []
    latest_event_timestamp = None

    try:
        for _, row in df.iterrows():
            batch.append(make_record(row))
            if len(batch) < args.reorder_buffer:
                continue

            latest_event_timestamp = send_batch(
                producer, batch, args.topic, args.speedup, args.late_delay,
                latest_event_timestamp
            )
            batch.clear()

        if batch:
            send_batch(
                producer, batch, args.topic, args.speedup, args.late_delay,
                latest_event_timestamp
            )
    finally:
        producer.close()


if __name__ == "__main__":
    main()
