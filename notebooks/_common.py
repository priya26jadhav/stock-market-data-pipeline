# Databricks notebook source
import os, sys
sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "stock")
dbutils.widgets.text("run_id", "manual")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
run_id = dbutils.widgets.get("run_id")
db = f"{catalog}.{schema}"
volume = f"/Volumes/{catalog}/{schema}/landing"
