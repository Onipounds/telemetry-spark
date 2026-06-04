import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import duckdb
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[*]").appName("parity")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = "reading_id long, device_id string, metric string, value double, reading_ts timestamp"
readings = spark.read.csv("readings_big.csv", header=True, schema=schema)

# Spark's hourly aggregate -> pandas (17k rows, small)
spark_hourly = (readings
    .withColumn("hour", F.date_format(F.date_trunc("hour", "reading_ts"), "yyyy-MM-dd HH:mm:ss"))
    .groupBy("device_id", "metric", "hour")
    .agg(F.avg("value").alias("avg_value"), F.count("*").alias("n_readings"))
    .toPandas())
spark.stop()

# The IDENTICAL aggregation in DuckDB, straight off the CSV
duck_hourly = duckdb.sql("""
    SELECT device_id, metric,
           strftime(date_trunc('hour', reading_ts::timestamp), '%Y-%m-%d %H:%M:%S') AS hour,
           avg(value) AS avg_value,
           count(*)   AS n_readings
    FROM 'readings_big.csv'
    GROUP BY 1, 2, 3
""").df()

m = spark_hourly.merge(duck_hourly, on=["device_id", "metric", "hour"],
                       suffixes=("_spark", "_duck"), how="outer", indicator=True)
only_one_side = int((m["_merge"] != "both").sum())
avg_diff = (m["avg_value_spark"] - m["avg_value_duck"]).abs().max()
n_diff   = int((m["n_readings_spark"] - m["n_readings_duck"]).abs().max())

print("Spark groups :", len(spark_hourly))
print("DuckDB groups:", len(duck_hourly))
print("rows on only one side:", only_one_side)
print("max avg_value diff   :", avg_diff)
print("max n_readings diff  :", n_diff)
ok = (only_one_side == 0) and (avg_diff < 1e-6) and (n_diff == 0)
print("PARITY:", "MATCH" if ok else "MISMATCH")