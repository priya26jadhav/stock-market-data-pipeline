from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from helpers import bar, bronze, overview
from stocklib import transforms as T


def test_parse_types_and_bad_numbers(spark):
    rows = T.parse_daily(bronze(spark, {"2026-01-08": bar(close="abc")})).collect()
    assert rows[0].trade_date == date(2026, 1, 8)
    assert rows[0].volume == 100 and rows[0].close is None


def test_quality_rules_name_the_failure(spark):
    good, bad = T.apply_quality_rules(T.parse_daily(bronze(spark, {
        "2026-01-07": bar(), "2026-01-08": bar(high=5), "2026-01-09": bar(close="abc")})))
    assert good.count() == 1
    failed = {r.trade_date.day: r.failed_rules for r in bad.collect()}
    assert "high_below_low" in failed[8]
    assert failed[9] == ["missing_value"]


def test_latest_fetch_wins(spark):
    old = bronze(spark, {"2026-01-08": bar(close=11)})
    new = bronze(spark, {"2026-01-08": bar(close=11.5)}, fetched="2026-01-11T00:00:00+00:00")
    rows = T.latest_per_key(T.parse_daily(old.union(new)), ["symbol", "trade_date"]).collect()
    assert [r.close for r in rows] == [11.5]


def test_overview_hash_changes_with_sector(spark):
    a = T.parse_overview(overview(spark, "TECH", "2026-01-01T00:00:00+00:00")).first()
    b = T.parse_overview(overview(spark, "SERVICES", "2026-01-02T00:00:00+00:00")).first()
    assert a.attr_hash != b.attr_hash


def test_fact_measures_and_company_version(spark):
    days = {str(date(2026, 1, 1) + timedelta(days=i)): bar(open_=10 + i, high=12 + i,
            low=9 + i, close=10 + i) for i in range(8)}
    companies = spark.createDataFrame(
        [("old", "IBM", date(1900, 1, 1), date(2026, 1, 5)),
         ("new", "IBM", date(2026, 1, 5), date(9999, 12, 31))],
        "company_sk string, symbol string, valid_from date, valid_to date")
    rows = T.build_fact(T.parse_daily(bronze(spark, days)), companies) \
        .orderBy("trade_date").collect()
    assert len(rows) == 8
    assert [r.company_sk for r in rows] == ["old"] * 4 + ["new"] * 4
    assert rows[1].daily_return == pytest.approx(0.1)
    assert rows[5].moving_avg_7 is None
    assert rows[6].moving_avg_7 == pytest.approx(13.0)
    assert rows[0].date_key == 20260101


def test_dim_date(spark):
    row = T.build_dim_date(T.parse_daily(bronze(spark, {"2026-01-08": bar()}))).first()
    assert (row.date_key, row.quarter, row.day_name) == (20260108, 1, "Thursday")
