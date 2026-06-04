# Telemetry Spark

PySpark batch processing of device telemetry **at scale**. It recomputes the same
hourly-aggregate and z-score-anomaly logic as the dbt Telemetry Warehouse, but on
~2 million rows — and parity-checks the result against DuckDB to prove it's correct.

## What it does

- **generate_data.py** — generates ~2M synthetic readings (8 devices, 3 metrics, 30 days,
  ~0.1% injected anomalies) into `readings_big.csv`.
- **spark_job.py** — reads the CSV and, in Spark:
  - hourly aggregate: average value + count per device / metric / hour (mirrors `readings_hourly`)
  - z-score anomalies: per device/metric mean & stddev, flag `|z| > 3` (mirrors `readings_flagged`)
  - writes results as partitioned Parquet (`output/hourly` partitioned by metric, `output/anomalies`)
- **parity_check.py** — runs the identical hourly aggregation in DuckDB on the same file
  and compares: 17,280 groups, 0 rows on only one side, max average difference ~1e-14.
  Spark and SQL agree exactly.

## Stack

- PySpark 3.5 on Python 3.11 (local mode)
- DuckDB as the independent parity reference
- Parquet output, Hive-partitioned

## Run it

```bash
python generate_data.py     # build the ~2M-row CSV
python spark_job.py         # transform + write partitioned Parquet
python parity_check.py      # verify Spark == SQL on the same data
```

## Notes

Same transformation as the dbt Telemetry Warehouse, proven at 2M-row scale and verified
against SQL. The dataset and Parquet output are git-ignored because they regenerate.

Windows/Spark setup that this project relies on: pin Spark to a supported Python (3.11 —
3.13 breaks the Python worker), set `PYSPARK_PYTHON` to the venv interpreter so Spark doesn't
grab the Microsoft Store stub, and set `HADOOP_HOME` with `winutils` for local Parquet writes.
