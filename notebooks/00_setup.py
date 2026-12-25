# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

from stocklib import loads

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {db}.landing")
loads.create_tables(spark, db)
