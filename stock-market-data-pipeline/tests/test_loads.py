from datetime import date

import pytest

from helpers import bar, bronze, overview
from stocklib import loads, transforms as T


def test_rerun_does_not_duplicate(spark, db):
    rows = T.parse_daily(bronze(spark, {"2026-01-08": bar(), "2026-01-09": bar()}))
    loads.merge_prices(spark, db, rows)
    loads.merge_prices(spark, db, rows)
    assert spark.table("t.silver_daily_price").count() == 2


def test_correction_wins_but_old_replay_does_not(spark, db):
    old = T.parse_daily(bronze(spark, {"2026-01-08": bar(close=11)}))
    new = T.parse_daily(bronze(spark, {"2026-01-08": bar(close=11.5)},
                               fetched="2026-01-11T00:00:00+00:00"))
    for rows in (old, new, old):
        loads.merge_prices(spark, db, rows)
    assert spark.table("t.silver_daily_price").first()["close"] == 11.5


def test_bad_rows_are_quarantined_once(spark, db):
    rows = T.parse_daily(bronze(spark, {
        "2026-01-07": bar(),
        "2026-01-08": bar(high=5),
        "2026-01-09": bar(close="abc"),
    }))
    assert loads.merge_prices(spark, db, rows) == (3, 1, 2)
    loads.merge_prices(spark, db, rows)
    assert spark.table("t.silver_quarantine").count() == 2


def test_scd2_keeps_history(spark, db):
    for sector, day in [("TECH", "01"), ("TECH", "02"), ("SERVICES", "05"), ("SERVICES", "05")]:
        source = overview(spark, sector, f"2026-01-{day}T00:00:00+00:00")
        loads.merge_company_scd2(spark, db, T.parse_overview(source))
    rows = spark.table("t.dim_company").orderBy("valid_from").collect()
    assert [(r.sector, r.is_current) for r in rows] == [("TECH", False), ("SERVICES", True)]
    assert rows[0].valid_to == rows[1].valid_from == date(2026, 1, 5)


def test_gold_joins_the_right_company_version(spark, db):
    for sector, day in [("TECH", "01"), ("SERVICES", "09")]:
        source = overview(spark, sector, f"2026-01-{day}T00:00:00+00:00")
        loads.merge_company_scd2(spark, db, T.parse_overview(source))
    loads.merge_prices(spark, db, T.parse_daily(bronze(spark, {
        "2026-01-08": bar(close=10), "2026-01-09": bar(close=11)})))
    assert loads.build_gold(spark, db) == 2
    result = (spark.table("t.fact_daily_price").join(spark.table("t.dim_company"),
              ["company_sk", "symbol"]).orderBy("trade_date").collect())
    assert [r.sector for r in result] == ["TECH", "SERVICES"]
    assert result[1].daily_return == pytest.approx(0.1)
    assert result[1].moving_avg_7 is None


def test_watermark_only_returns_new_rows(spark, db):
    spark.sql("CREATE TABLE t.b (ingested_at timestamp) USING DELTA")
    spark.sql("INSERT INTO t.b VALUES (timestamp'2026-01-01 00:00:00')")
    loads.save_watermark(spark, db, "x", loads.read_new(spark, db, "b", "x"))
    assert loads.read_new(spark, db, "b", "x").count() == 0
    spark.sql("INSERT INTO t.b VALUES (timestamp'2026-01-02 00:00:00')")
    assert loads.read_new(spark, db, "b", "x").count() == 1


def test_audit_appends(spark, db):
    loads.audit(spark, db, "1", "x", "SUCCESS", 3, 2, 1)
    assert spark.table("t.pipeline_audit").count() == 1
