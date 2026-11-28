import pandas as pd

df = pd.read_parquet("yellow_tripdata_2026-09.parquet")

print(df.head())
print(df.columns)
print(df.dtypes)