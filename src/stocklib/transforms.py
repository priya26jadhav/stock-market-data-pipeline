"""Pure DataFrame transformations (no table reads or writes)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PRICE_COLS = ["open", "high", "low", "close"]


def parse_daily(bronze: DataFrame) -> DataFrame:
    """One Bronze row per API response -> one row per symbol per trading day."""
    series = F.from_json(
        F.get_json_object("payload", "$['Time Series (Daily)']"),
        "map<string, map<string, string>>",
    )
    exploded = bronze.select(
        "symbol",
        F.expr("try_cast(fetched_at as timestamp)").alias("fetched_at"),
        F.explode(series).alias("day", "v"),
    )
    fields = {"open": "1. open", "high": "2. high", "low": "3. low", "close": "4. close"}
    return exploded.select(
        "symbol",
        F.expr("try_cast(day as date)").alias("trade_date"),
        *[F.col("v")[key].try_cast("double").alias(name) for name, key in fields.items()],
        F.col("v")["5. volume"].try_cast("bigint").alias("volume"),
        "fetched_at",
    )


def latest_per_key(df: DataFrame, keys: list, order_col: str = "fetched_at") -> DataFrame:
    window = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def apply_quality_rules(df: DataFrame):
    """Returns (good_rows, bad_rows). Bad rows say which rules they failed."""
    rules = {
        "missing_value": " OR ".join(
            f"{c} IS NULL" for c in ["trade_date", "volume", *PRICE_COLS]
        ),
        "non_positive_price": " OR ".join(f"{c} <= 0" for c in PRICE_COLS),
        "negative_volume": "volume < 0",
        "high_below_low": "high < low",
        "open_close_outside_range": "open > high OR open < low OR close > high OR close < low",
        "future_date": "trade_date > to_date(fetched_at)",
    }
    failed = F.array_compact(
        F.array(*[F.when(F.expr(rule), F.lit(name)) for name, rule in rules.items()])
    )
    checked = df.withColumn("failed_rules", failed)
    good = checked.filter(F.size("failed_rules") == 0).drop("failed_rules")
    bad = checked.filter(F.size("failed_rules") > 0)
    return good, bad


def parse_overview(bronze: DataFrame) -> DataFrame:
    def field(name):
        return F.get_json_object("payload", f"$.{name}")

    parsed = bronze.select(
        "symbol",
        field("Name").alias("company_name"),
        field("Sector").alias("sector"),
        field("Industry").alias("industry"),
        field("Exchange").alias("exchange"),
        F.expr("try_cast(fetched_at as timestamp)").alias("fetched_at"),
    )
    attrs = ["company_name", "sector", "industry", "exchange"]
    return latest_per_key(parsed, ["symbol"]).withColumn(
        "attr_hash",
        F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in attrs]), 256),
    )


def build_fact(prices: DataFrame, companies: DataFrame) -> DataFrame:
    by_date = Window.partitionBy("symbol").orderBy("trade_date")

    def rolling(rows, expr):
        window = by_date.rowsBetween(-(rows - 1), 0)
        # NULL until the window is full, instead of a misleading partial average.
        return F.when(F.count("close").over(window) == rows, expr.over(window))

    measures = (
        prices.withColumn("prev_close", F.lag("close").over(by_date))
        .withColumn("daily_return", F.col("close") / F.col("prev_close") - 1)
        .withColumn("moving_avg_7", rolling(7, F.avg("close")))
        .withColumn("moving_avg_30", rolling(30, F.avg("close")))
        .withColumn("volatility_20", rolling(20, F.stddev("daily_return")))
    )
    dim = companies.select("company_sk", F.col("symbol").alias("d_symbol"), "valid_from", "valid_to")
    on = (
        (F.col("symbol") == F.col("d_symbol"))
        & (F.col("trade_date") >= F.col("valid_from"))
        & (F.col("trade_date") < F.col("valid_to"))
    )
    return (
        measures.join(dim, on, "left")
        .withColumn("date_key", F.date_format("trade_date", "yyyyMMdd").cast("int"))
        .drop("d_symbol", "valid_from", "valid_to", "fetched_at")
    )


def build_dim_date(prices: DataFrame) -> DataFrame:
    return prices.select("trade_date").distinct().select(
        F.date_format("trade_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("trade_date").alias("date"),
        F.year("trade_date").alias("year"),
        F.quarter("trade_date").alias("quarter"),
        F.month("trade_date").alias("month"),
        F.date_format("trade_date", "EEEE").alias("day_name"),
    )
