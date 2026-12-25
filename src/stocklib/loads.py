"""Idempotent Delta writes: running any of these twice gives the same result."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from stocklib import transforms as T

PRICE_DDL = """symbol string, trade_date date, open double, high double, low double,
close double, volume bigint, fetched_at timestamp"""


def create_tables(spark, db):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {db}.silver_daily_price ({PRICE_DDL}) USING DELTA")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {db}.silver_quarantine
        ({PRICE_DDL}, failed_rules array<string>) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {db}.dim_company (
        company_sk string, symbol string, company_name string, sector string,
        industry string, exchange string, attr_hash string, valid_from date,
        valid_to date, is_current boolean, loaded_at timestamp) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {db}.etl_watermark
        (source string, last_ingested_at timestamp) USING DELTA""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {db}.pipeline_audit (
        run_id string, task string, status string, rows_in bigint, rows_loaded bigint,
        rows_rejected bigint, message string, logged_at timestamp) USING DELTA""")


def audit(spark, db, run_id, task, status, rows_in=0, rows_loaded=0, rows_rejected=0, message=""):
    row = [(run_id, task, status, rows_in, rows_loaded, rows_rejected, message)]
    schema = """run_id string, task string, status string, rows_in bigint,
        rows_loaded bigint, rows_rejected bigint, message string"""
    spark.createDataFrame(row, schema).withColumn("logged_at", F.current_timestamp()) \
        .write.format("delta").mode("append").saveAsTable(f"{db}.pipeline_audit")


def merge_prices(spark, db, parsed: DataFrame):
    """Upsert parsed price rows. Returns (rows_in, rows_good, rows_rejected)."""
    good, bad = T.apply_quality_rules(parsed)
    good = T.latest_per_key(good, ["symbol", "trade_date"])
    counts = (parsed.count(), good.count(), bad.count())

    # Newer fetch wins, so corrected prices update and old replays do not.
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in [*T.PRICE_COLS, "volume"])
    (DeltaTable.forName(spark, f"{db}.silver_daily_price").alias("t")
        .merge(good.alias("s"), "t.symbol = s.symbol AND t.trade_date = s.trade_date")
        .whenMatchedUpdateAll(condition=f"s.fetched_at > t.fetched_at AND ({changed})")
        .whenNotMatchedInsertAll()
        .execute())

    bad = bad.dropDuplicates(["symbol", "trade_date", "fetched_at"])
    (DeltaTable.forName(spark, f"{db}.silver_quarantine").alias("t")
        .merge(bad.alias("s"), """t.symbol = s.symbol AND t.trade_date <=> s.trade_date
               AND t.fetched_at <=> s.fetched_at""")
        .whenNotMatchedInsertAll()
        .execute())
    return counts


def read_new(spark, db, bronze_table, source, reprocess_from=None):
    """Bronze rows not yet processed. reprocess_from (yyyy-mm-dd) forces a replay."""
    bronze = spark.table(f"{db}.{bronze_table}")
    if reprocess_from:
        return bronze.filter(F.col("ingested_at") >= F.to_timestamp(F.lit(reprocess_from)))
    mark = spark.table(f"{db}.etl_watermark").filter(F.col("source") == source) \
        .agg(F.max("last_ingested_at")).first()[0]
    return bronze if mark is None else bronze.filter(F.col("ingested_at") > F.lit(mark))


def save_watermark(spark, db, source, batch: DataFrame):
    """Call only after the load succeeded, so a failed run is retried."""
    mark = batch.agg(F.max("ingested_at").alias("last_ingested_at")) \
        .filter("last_ingested_at IS NOT NULL").withColumn("source", F.lit(source))
    (DeltaTable.forName(spark, f"{db}.etl_watermark").alias("t")
        .merge(mark.alias("s"), "t.source = s.source")
        .whenMatchedUpdate(
            condition="s.last_ingested_at > t.last_ingested_at",
            set={"last_ingested_at": "s.last_ingested_at"})
        .whenNotMatchedInsertAll()
        .execute())


def merge_company_scd2(spark, db, updates: DataFrame):
    """SCD Type 2: close the old version, then insert the new one."""
    table = f"{db}.dim_company"
    target = DeltaTable.forName(spark, table)

    (target.alias("t")
        .merge(updates.alias("s"), "t.symbol = s.symbol AND t.is_current")
        .whenMatchedUpdate(
            condition="t.attr_hash <> s.attr_hash AND to_date(s.fetched_at) > t.valid_from",
            set={"is_current": "false", "valid_to": "to_date(s.fetched_at)"})
        .execute())

    current = spark.table(table).filter("is_current").select("symbol")
    known = spark.table(table).select("symbol").distinct().withColumn("seen", F.lit(True))
    new_rows = (
        updates.join(current, "symbol", "left_anti")
        .join(known, "symbol", "left")
        # A first version covers all earlier prices.
        .withColumn("valid_from", F.when(F.col("seen"), F.to_date("fetched_at"))
                    .otherwise(F.to_date(F.lit("1900-01-01"))))
        .withColumn("valid_to", F.to_date(F.lit("9999-12-31")))
        .withColumn("is_current", F.lit(True))
        .withColumn("loaded_at", F.current_timestamp())
        .withColumn("company_sk", F.sha2(F.concat_ws("|", "symbol", "valid_from"), 256))
        .select(*spark.table(table).columns)
    )
    new_rows.write.format("delta").mode("append").saveAsTable(table)


def build_gold(spark, db):
    """Full rebuild: simple, and cheap at this data size."""
    prices = spark.table(f"{db}.silver_daily_price")
    tables = {
        "fact_daily_price": T.build_fact(prices, spark.table(f"{db}.dim_company")),
        "dim_date": T.build_dim_date(prices),
    }
    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
            .saveAsTable(f"{db}.{name}")
    return spark.table(f"{db}.fact_daily_price").count()
