# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F
from stocklib import loads

for kind in ["daily", "overview"]:
    table = f"{db}.bronze_{kind}_raw"
    stream = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("pathGlobFilter", "*.json")
        .schema("symbol string, fetched_at string, payload string")
        .load(f"{volume}/{kind}")
        .select("*",
                F.col("_metadata.file_path").alias("source_file"),
                F.current_timestamp().alias("ingested_at")))
    query = (stream.writeStream
        .option("checkpointLocation", f"{volume}/_checkpoints/{kind}")
        .trigger(availableNow=True)
        .toTable(table))
    query.awaitTermination()
    rows = sum(p["numInputRows"] for p in query.recentProgress)
    loads.audit(spark, db, run_id, f"bronze_{kind}", "SUCCESS", rows, rows)
