import json
import time
import pandas as pd
from kafka import KafkaProducer

import random

df = pd.read_parquet("yellow_tripdata_2026-09.parquet")

producer = KafkaProducer(bootstrap_servers='localhost:9092', security_protocol="PLAINTEXT")

while True:
    for _, row in df.iterrows():
        record = row.to_dict()

        record["tpep_pickup_datetime"] = (record["tpep_pickup_datetime"].isoformat())
        record["tpep_dropoff_datetime"] = (record["tpep_dropoff_datetime"].isoformat())

        record = {
            k: None if pd.isna(v) else v
            for k, v in record.items()
        }

        print(json.dumps(record))

        producer.send(topic="sensors",value=json.dumps(record).encode("utf-8"))
        time.sleep(random.uniform(0.5, 2.0))
