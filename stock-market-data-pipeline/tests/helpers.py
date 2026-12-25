import json


def bar(open_=10, high=12, low=9, close=11, volume=100):
    values = [open_, high, low, close, volume]
    keys = ["1. open", "2. high", "3. low", "4. close", "5. volume"]
    return dict(zip(keys, map(str, values)))


def bronze(spark, days, fetched="2026-01-10T00:00:00+00:00", symbol="IBM"):
    payload = json.dumps({"Time Series (Daily)": days})
    return spark.createDataFrame([(symbol, fetched, payload)],
                                 "symbol string, fetched_at string, payload string")


def overview(spark, sector, fetched):
    payload = json.dumps({"Symbol": "IBM", "Name": "IBM", "Sector": sector})
    return spark.createDataFrame([("IBM", fetched, payload)],
                                 "symbol string, fetched_at string, payload string")
