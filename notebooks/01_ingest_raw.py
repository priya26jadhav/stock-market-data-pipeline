# Databricks notebook source
# MAGIC %run ./_common

# COMMAND ----------

import glob
import time
from datetime import date
from stocklib import api, loads

dbutils.widgets.text("symbols", "IBM,AAPL,MSFT,GOOGL,AMZN,NVDA,META,TSLA,ORCL,INTC")
dbutils.widgets.text("run_date", "")
dbutils.widgets.dropdown("fetch_overview", "auto", ["auto", "yes", "no"])

symbols = [s.strip().upper() for s in dbutils.widgets.get("symbols").split(",") if s.strip()]
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
choice = dbutils.widgets.get("fetch_overview")
# Company details rarely change: fetch on Tuesdays, or for a symbol not fetched before.
weekly = date.fromisoformat(run_date).weekday() == 1

def wanted(kind, symbol):
    if kind == "daily" or choice == "yes":
        return True
    return choice == "auto" and (weekly or not glob.glob(f"{volume}/overview/{symbol}_*.json"))

api_key = dbutils.secrets.get(scope="stock", key="alpha_vantage_key")

# COMMAND ----------

os.makedirs(f"{volume}/daily", exist_ok=True)
os.makedirs(f"{volume}/overview", exist_ok=True)
landed, skipped, failures = 0, 0, []
requests_to_make = [(kind, symbol) for kind in ["daily", "overview"]
                    for symbol in symbols if wanted(kind, symbol)]
for kind, symbol in requests_to_make:
    if api.already_landed(volume, kind, symbol, run_date):
        skipped += 1          # a re-run does not use up API quota
        continue
    try:
        api.land(volume, kind, symbol, run_date, api.fetch(kind, symbol, api_key))
        landed += 1
    except api.QuotaError as error:
        failures.append(f"{kind}/{symbol}: {error}")
        break                 # limit reached: more calls would also fail
    except api.ApiError as error:
        failures.append(f"{kind}/{symbol}: {error}")
    time.sleep(15)            # stay well inside the free tier's rate limit

status = "FAILED" if failures else "SUCCESS"
message = f"skipped={skipped}; " + " | ".join(failures)
loads.audit(spark, db, run_id, "ingest", status, landed + len(failures), landed,
            len(failures), message[:2000])
if failures:
    raise RuntimeError(message)   # job retries; files already saved are skipped
