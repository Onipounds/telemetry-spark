import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"                    # so Spark finds winutils
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession, functions as F, Window

spark = (SparkSession.builder
         .master("local[*]").appName("telemetry-spark")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = "reading_id long, device_id string, metric string, value double, reading_ts timestamp"
readings = spark.read.csv("readings_big.csv", header=True, schema=schema)
print("total rows:", readings.count())

# Stage 1: hourly aggregate (readings_hourly)
hourly = (readings
          .withColumn("hour", F.date_trunc("hour", "reading_ts"))
          .groupBy("device_id", "metric", "hour")
          .agg(F.round(F.avg("value"), 6).alias("avg_value"),
               F.count("*").alias("n_readings")))
print("hourly aggregate rows:", hourly.count())

# Stage 2: z-score anomalies (readings_flagged)
w = Window.partitionBy("device_id", "metric")
anomalies = (readings
             .withColumn("mean_v", F.avg("value").over(w))
             .withColumn("std_v",  F.stddev("value").over(w))
             .withColumn("zscore", (F.col("value") - F.col("mean_v")) / F.col("std_v"))
             .filter(F.abs("zscore") > 3)
             .select("reading_id", "device_id", "metric", "value",
                     F.round("zscore", 3).alias("zscore")))
print("anomalies flagged:", anomalies.count())

# Stage 3: write Parquet (this is the step that needs winutils)
hourly.write.mode("overwrite").partitionBy("metric").parquet("output/hourly")
anomalies.write.mode("overwrite").parquet("output/anomalies")
print("wrote Parquet: output/hourly (partitioned by metric) + output/anomalies")

spark.stop()