"""Alpha Vantage client. No Spark here, so it can be tested on its own."""
import json
import os
import time
from datetime import datetime, timezone

import requests

BASE_URL = "https://www.alphavantage.co/query"
FUNCTIONS = {"daily": "TIME_SERIES_DAILY", "overview": "OVERVIEW"}
EXPECTED_KEY = {"daily": "Time Series (Daily)", "overview": "Symbol"}


class ApiError(Exception):
    pass


class QuotaError(ApiError):
    pass


def validate(kind, body):
    """Alpha Vantage returns HTTP 200 for errors, so check the body."""
    if EXPECTED_KEY[kind] in body:
        return body
    if "Information" in body or "Note" in body:
        raise QuotaError(body.get("Information") or body.get("Note"))
    raise ApiError(body.get("Error Message") or f"Unexpected response keys: {list(body)}")


def fetch(kind, symbol, api_key, retries=3, wait=15, get=requests.get, sleep=time.sleep):
    params = {"function": FUNCTIONS[kind], "symbol": symbol, "apikey": api_key}
    for attempt in range(1, retries + 1):
        try:
            response = get(BASE_URL, params=params, timeout=30)
            response.raise_for_status()
            return validate(kind, response.json())
        except (requests.RequestException, ValueError, QuotaError) as error:
            if attempt == retries:
                # Never put the request URL in an error: it contains the API key.
                if isinstance(error, QuotaError):
                    raise QuotaError(str(error).replace(api_key, "***")) from None
                raise ApiError(f"{symbol}: {type(error).__name__} after {retries} tries") from None
            sleep(wait * attempt)


def land(folder, kind, symbol, run_date, body):
    """Write one raw response. Returns the file path."""
    os.makedirs(f"{folder}/{kind}", exist_ok=True)
    path = f"{folder}/{kind}/{symbol}_{run_date}.json"
    record = {
        "symbol": symbol,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "payload": json.dumps(body),
    }
    with open(path + ".tmp", "w") as handle:
        json.dump(record, handle)
    os.replace(path + ".tmp", path)  # no half-written .json files
    return path


def already_landed(folder, kind, symbol, run_date):
    return os.path.exists(f"{folder}/{kind}/{symbol}_{run_date}.json")
