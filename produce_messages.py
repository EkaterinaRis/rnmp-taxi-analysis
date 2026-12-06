import argparse
import json
import time
from datetime import timezone
import pandas as pd
from kafka import KafkaProducer

MAX_REORDER_SPAN_MS = 50 * 60 * 1000
MAX_EVENT_GAP_MS = 60 * 1000

def event_timestamp(value):
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(timezone.utc)
    else:
        timestamp = timestamp.tz_convert(timezone.utc)
    return int(timestamp.timestamp() * 1000)

def make_record(row, replay_timestamp):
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

    timestamp_offset_ms = replay_timestamp - event_timestamp(row["tpep_pickup_datetime"])
    record["timestamp"] = replay_timestamp
    if timestamp_offset_ms:
        for field in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
            if record[field] is not None:
                record[field] = (
                    pd.Timestamp(record[field])
                    + pd.Timedelta(milliseconds=timestamp_offset_ms)
                ).isoformat()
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
        print(record)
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
                        help="Maximum records per batch; the earliest record is sent last.")
    parser.add_argument("--late-delay", type=float, default=0.25,
                        help="Extra processing-time delay in seconds for each late record.")
    parser.add_argument("--once", action="store_true",
                        help="Replay the parquet file once instead of continuously.")
    args = parser.parse_args()

    if args.speedup <= 0:
        parser.error("--speedup must be greater than zero")
    if args.reorder_buffer < 2:
        parser.error("--reorder-buffer must be at least 2")
    if args.late_delay < 0:
        parser.error("--late-delay cannot be negative")

    df = pd.read_parquet("yellow_tripdata_2026-09.parquet")
    df = df[df["tpep_pickup_datetime"].dt.date == pd.Timestamp("2026-09-01").date()]
    df = df.sort_values("tpep_pickup_datetime", kind="stable")
    event_time_offsets = (
        pd.to_datetime(df["tpep_pickup_datetime"], utc=True)
        .diff()
        .dt.total_seconds()
        .mul(1000)
        .clip(lower=0, upper=MAX_EVENT_GAP_MS)
        .fillna(0)
        .astype("int64")
        .cumsum()
        .to_numpy()
    )
    cycle_duration_ms = int(event_time_offsets[-1]) + 1
    cycle_start_timestamp = int(time.time() * 1000)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    latest_event_timestamp = None

    try:
        while True:
            batch = []
            for (_, row), event_time_offset in zip(df.iterrows(), event_time_offsets):
                record = make_record(row, cycle_start_timestamp + int(event_time_offset))
                if batch and record["timestamp"] - batch[0]["timestamp"] > MAX_REORDER_SPAN_MS:
                    latest_event_timestamp = send_batch(
                        producer, batch, args.topic, args.speedup, args.late_delay,
                        latest_event_timestamp
                    )
                    batch.clear()

                batch.append(record)
                if len(batch) < args.reorder_buffer:
                    continue

                latest_event_timestamp = send_batch(
                    producer, batch, args.topic, args.speedup, args.late_delay,
                    latest_event_timestamp
                )
                batch.clear()

            if batch:
                latest_event_timestamp = send_batch(
                    producer, batch, args.topic, args.speedup, args.late_delay,
                    latest_event_timestamp
                )
            if args.once:
                break
            cycle_start_timestamp += cycle_duration_ms
    finally:
        producer.close()


if __name__ == "__main__":
    main()
