# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

from stocklib import loads

rows = loads.build_gold(spark, db)
loads.audit(spark, db, run_id, "gold", "SUCCESS", rows, rows)
