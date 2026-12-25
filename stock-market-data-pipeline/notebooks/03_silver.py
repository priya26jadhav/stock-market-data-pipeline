# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

from stocklib import loads, transforms as T

dbutils.widgets.text("reprocess_from", "")   # yyyy-mm-dd to replay Bronze
reprocess_from = dbutils.widgets.get("reprocess_from") or None

# COMMAND ----------

batch = loads.read_new(spark, db, "bronze_daily_raw", "daily", reprocess_from)
rows_in, good, bad = loads.merge_prices(spark, db, T.parse_daily(batch))
loads.save_watermark(spark, db, "daily", batch)
loads.audit(spark, db, run_id, "silver_price", "SUCCESS", rows_in, good, bad)

# COMMAND ----------

batch = loads.read_new(spark, db, "bronze_overview_raw", "overview", reprocess_from)
updates = T.parse_overview(batch)
count = updates.count()
loads.merge_company_scd2(spark, db, updates)
loads.save_watermark(spark, db, "overview", batch)
loads.audit(spark, db, run_id, "dim_company", "SUCCESS", count, count)
