#!/usr/bin/env python3
"""
Optimized PySpark Stock Market Data Pipeline & Analytics
========================================================
Covers all assignment requirements strictly in PySpark (zero pandas):
  1(b) Single-pass Fill Rate Report across all 9 raw columns (overall & per exchange)
  1(c) Structural / type cleaning (nulls, empties, non-numeric strings, bad dates)
  1(d) Logical / domain validation (OHLC invariants, >0 prices, >=0 volume, date bounds, dedup)
       + Medallion Quarantine (Dead-Letter) Parquet table for rejected rows
  1(e) Data Cleanliness Percentage (post_cleaning_count / source_count * 100)
  1(f) Industry-grade financial enrichments & quant risk checks (returns, volatility, dollar volume,
       20-day SMA, running max drawdown %, corporate action/split discontinuity detector, risk flags)
  1(g) Performance & space optimization (explicit schema, single-pass groupBy agg, ANSI-safe try_cast,
       AQE, Kryo, Snappy Parquet partitioning, zero UDFs) + Before/After Benchmark & Catalyst plan proof
  2(a) Above-average profit dates per exchange for a given Ticker (Window avg, no self-join)
  2(b) Multi-exchange highest volume exchange (>= 2 exchanges, single-pass conditional agg)
"""

from __future__ import annotations

import argparse
import contextlib
import io
import os
import sys
import time
from pathlib import Path

# Auto-configure JAVA_HOME on macOS if unset and JDK 21 is present
if not os.environ.get("JAVA_HOME"):
    default_jdk = Path("/Library/Java/JavaVirtualMachines/jdk-21.jdk/Contents/Home")
    if default_jdk.exists():
        os.environ["JAVA_HOME"] = str(default_jdk)

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


# ---------------------------------------------------------------------------
# Configuration & Explicit Raw Schema (avoids costly inferSchema 2nd pass)
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = BASE_DIR / "output"
WAREHOUSE_DIR = OUTPUT_DIR / "warehouse"
REPORTS_DIR = OUTPUT_DIR / "reports"
CHARTS_DIR = OUTPUT_DIR / "charts"

SOURCE_FILES = [
    str(BASE_DIR / "NASDAQ 1962-2024.csv"),
    str(BASE_DIR / "NYSE 1962-2024.csv"),
    str(BASE_DIR / "NYSE A 1973-2024.csv"),
    str(BASE_DIR / "OTC 1972-2024.csv"),
]

VALID_EXCHANGES = ["NASDAQ", "NYSE", "NYSE A", "OTC"]
MIN_VALID_DATE = "1962-01-01"
MAX_VALID_DATE = "2024-12-31"

# Read all columns as STRING first so Spark does not fail or silently drop
# dirty tokens (e.g., "NA" / "null" in numeric columns) and does NOT corrupt
# valid ticker symbol "NA" (Nano Labs Ltd. on NASDAQ).
RAW_SCHEMA = StructType([
    StructField("Date", StringType(), True),
    StructField("Ticker", StringType(), True),
    StructField("Exchange", StringType(), True),
    StructField("Open", StringType(), True),
    StructField("High", StringType(), True),
    StructField("Low", StringType(), True),
    StructField("Close", StringType(), True),
    StructField("Adj Close", StringType(), True),
    StructField("Volume", StringType(), True),
])

COLUMN_MAPPING = [
    ("Date", "trade_date"),
    ("Ticker", "ticker"),
    ("Exchange", "exchange_code"),
    ("Open", "open_price"),
    ("High", "high_price"),
    ("Low", "low_price"),
    ("Close", "close_price"),
    ("Adj Close", "adj_close_price"),
    ("Volume", "volume"),
]


def create_spark_session(app_name: str = "StockMarketPySparkPipeline") -> SparkSession:
    """Create a tuned local SparkSession with AQE, Kryo, and Snappy Parquet."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "44")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_and_parse_raw(spark: SparkSession) -> DataFrame:
    """
    Single-pass CSV ingestion with explicit schema + non-destructive typed parsing.
    Uses Spark SQL try_cast so dirty strings safely evaluate to NULL without crashing.
    """
    raw_df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(RAW_SCHEMA)
        .csv(SOURCE_FILES)
    )

    date_str = F.trim(F.col("Date"))
    ticker_str = F.trim(F.col("Ticker"))
    exchange_str = F.trim(F.col("Exchange"))

    # Reject malformed formats and placeholder times/dates like '00:00:00' or '0000-00-00'
    parsed_date = F.when(
        date_str.rlike(r"^\d{4}-\d{2}-\d{2}$") & (~date_str.isin("0000-00-00", "00:00:00")),
        F.expr("try_cast(trim(Date) as DATE)"),
    )

    # Preserve genuine ticker "NA" (Nano Labs Ltd.) while rejecting empty / null-like markers
    valid_ticker_str = F.when(
        ticker_str.isNotNull()
        & (F.length(ticker_str) > 0)
        & (~ticker_str.isin("", "null", "NULL", "N/A", "n/a", "nan", "NaN", "None", "NONE", "-")),
        ticker_str,
    )

    valid_exchange_str = F.when(exchange_str.isin(VALID_EXCHANGES), exchange_str)

    def parse_double(col_name: str):
        val = F.expr(f"try_cast(trim(`{col_name}`) as DOUBLE)")
        return F.when(val.isNotNull() & (~F.isnan(val)) & (~val.isin(float("inf"), float("-inf"))), val)

    def parse_volume(col_name: str):
        val = F.expr(f"try_cast(trim(`{col_name}`) as DOUBLE)")
        return F.when(
            val.isNotNull() & (~F.isnan(val)) & (~val.isin(float("inf"), float("-inf"))),
            val.cast("BIGINT"),
        )

    return raw_df.select(
        date_str.alias("raw_date"),
        ticker_str.alias("raw_ticker"),
        exchange_str.alias("raw_exchange"),
        parsed_date.alias("trade_date"),
        valid_ticker_str.alias("ticker"),
        valid_exchange_str.alias("exchange_code"),
        parse_double("Open").alias("open_price"),
        parse_double("High").alias("high_price"),
        parse_double("Low").alias("low_price"),
        parse_double("Close").alias("close_price"),
        parse_double("Adj Close").alias("adj_close_price"),
        parse_volume("Volume").alias("volume"),
    )


def validation_predicates() -> dict[str, object]:
    """Return reusable Catalyst validation predicates for stages 1(c) and 1(d)."""
    is_structurally_valid = (
        F.col("trade_date").isNotNull()
        & F.col("ticker").isNotNull()
        & F.col("exchange_code").isNotNull()
        & F.col("open_price").isNotNull()
        & F.col("high_price").isNotNull()
        & F.col("low_price").isNotNull()
        & F.col("close_price").isNotNull()
        & F.col("adj_close_price").isNotNull()
        & F.col("volume").isNotNull()
    )
    is_date_in_range = (
        (F.col("trade_date") >= F.to_date(F.lit(MIN_VALID_DATE)))
        & (F.col("trade_date") <= F.to_date(F.lit(MAX_VALID_DATE)))
    )
    is_positive_prices = (
        (F.col("open_price") > 0.0)
        & (F.col("high_price") > 0.0)
        & (F.col("low_price") > 0.0)
        & (F.col("close_price") > 0.0)
        & (F.col("adj_close_price") > 0.0)
    )
    is_non_neg_volume = F.col("volume") >= 0
    is_ohlc_consistent = (
        (F.col("low_price") <= F.col("high_price"))
        & (F.col("open_price") >= F.col("low_price"))
        & (F.col("open_price") <= F.col("high_price"))
        & (F.col("close_price") >= F.col("low_price"))
        & (F.col("close_price") <= F.col("high_price"))
    )
    return {
        "structural": is_structurally_valid,
        "date_range": is_date_in_range,
        "positive_prices": is_positive_prices,
        "non_neg_volume": is_non_neg_volume,
        "ohlc": is_ohlc_consistent,
        "all_valid": (
            is_structurally_valid
            & is_date_in_range
            & is_positive_prices
            & is_non_neg_volume
            & is_ohlc_consistent
        ),
    }


def profile_raw_in_single_pass(spark: SparkSession, parsed_df: DataFrame) -> tuple[DataFrame, dict]:
    """
    Optimization: Computes BOTH Requirement 1(b) Fill Rate Report AND all Stage 1(c)/1(d)
    pre-dedup audit counts per exchange in a SINGLE scan over the raw CSVs (no raw cache needed).
    """
    preds = validation_predicates()

    agg_exprs = [
        F.count(F.lit(1)).alias("source_count"),
        F.sum(F.when(preds["structural"], 1).otherwise(0)).alias("post_structural_count"),
        F.sum(F.when(preds["structural"] & (~preds["date_range"]), 1).otherwise(0)).alias("bad_date_range"),
        F.sum(F.when(preds["structural"] & (~preds["positive_prices"]), 1).otherwise(0)).alias("non_positive_price"),
        F.sum(F.when(preds["structural"] & (~preds["non_neg_volume"]), 1).otherwise(0)).alias("negative_volume"),
        F.sum(
            F.when(preds["structural"] & preds["positive_prices"] & (~preds["ohlc"]), 1).otherwise(0)
        ).alias("ohlc_inconsistent"),
        F.sum(F.when(preds["all_valid"], 1).otherwise(0)).alias("post_logical_pre_dedup"),
    ]

    for raw_name, typed_name in COLUMN_MAPPING:
        agg_exprs.append(
            F.sum(F.when(F.col(typed_name).isNotNull(), 1).otherwise(0)).alias(f"valid_{raw_name}")
        )

    per_exch_rows = parsed_df.groupBy("raw_exchange").agg(*agg_exprs).collect()

    total_source = sum(int(r["source_count"]) for r in per_exch_rows)
    fill_rows = []
    for raw_name, _ in COLUMN_MAPPING:
        valid_cnt = sum(int(r[f"valid_{raw_name}"]) for r in per_exch_rows)
        invalid_cnt = total_source - valid_cnt
        fill_pct = round((valid_cnt / total_source) * 100.0, 6) if total_source > 0 else 0.0
        fill_rows.append((raw_name, total_source, valid_cnt, invalid_cnt, fill_pct))

    fill_schema = StructType([
        StructField("column_name", StringType(), False),
        StructField("total_records", LongType(), False),
        StructField("valid_records", LongType(), False),
        StructField("invalid_or_null_records", LongType(), False),
        StructField("fill_rate_pct", DoubleType(), False),
    ])
    fill_rate_df = spark.createDataFrame(fill_rows, schema=fill_schema)

    audit = {
        "source_count": total_source,
        "post_structural_count": sum(int(r["post_structural_count"]) for r in per_exch_rows),
        "bad_date_range": sum(int(r["bad_date_range"]) for r in per_exch_rows),
        "non_positive_price": sum(int(r["non_positive_price"]) for r in per_exch_rows),
        "negative_volume": sum(int(r["negative_volume"]) for r in per_exch_rows),
        "ohlc_inconsistent": sum(int(r["ohlc_inconsistent"]) for r in per_exch_rows),
        "post_logical_pre_dedup": sum(int(r["post_logical_pre_dedup"]) for r in per_exch_rows),
        "per_exchange_source": {r["raw_exchange"]: int(r["source_count"]) for r in per_exch_rows},
    }
    audit["structural_dropped"] = audit["source_count"] - audit["post_structural_count"]
    return fill_rate_df, audit


def build_quarantine_table(parsed_df: DataFrame) -> DataFrame:
    """
    Medallion Quarantine (Dead-Letter) Table:
    Captures all rejected records with explicit rejection_reason for auditability & replay.
    """
    preds = validation_predicates()
    quarantine_df = (
        parsed_df
        .filter(~preds["all_valid"])
        .withColumn(
            "rejection_reason",
            F.when(~preds["structural"], F.lit("STRUCTURAL_INVALID"))
            .when(~preds["date_range"], F.lit("BAD_DATE_RANGE"))
            .when(~preds["positive_prices"], F.lit("NON_POSITIVE_PRICE"))
            .when(~preds["non_neg_volume"], F.lit("NEGATIVE_VOLUME"))
            .otherwise(F.lit("OHLC_INCONSISTENCY")),
        )
        .select(
            "raw_date",
            "raw_ticker",
            "raw_exchange",
            "open_price",
            "high_price",
            "low_price",
            "close_price",
            "adj_close_price",
            "volume",
            "rejection_reason",
        )
    )
    quarantine_df.write.mode("overwrite").parquet(str(WAREHOUSE_DIR / "quarantine_bad_records"))
    return spark_read_quarantine_summary(quarantine_df)


def spark_read_quarantine_summary(quarantine_df: DataFrame) -> DataFrame:
    """Aggregate quarantined counts by exchange and rejection reason."""
    return (
        quarantine_df.groupBy("raw_exchange", "rejection_reason")
        .agg(F.count(F.lit(1)).alias("rejected_rows"))
        .orderBy("raw_exchange", F.desc("rejected_rows"))
    )


def enrich_industry_metrics(clean_df: DataFrame) -> DataFrame:
    """
    Requirement 1(f): Additional Industry Requirements (Quant Financial Engineering & Risk):
      1. Daily Profit & Return %: close - open, ((close - open) / open) * 100
      2. Intraday Range & Volatility %: high - low, ((high - low) / open) * 100
      3. Dollar Volume (Institutional Liquidity): close * volume
      4. 20-Day Simple Moving Average (sma_20) & Trend Signal
      5. Running Peak & Maximum Drawdown % (unboundedPreceding -> currentRow)
      6. Corporate Action / Stock Split Discontinuity Detector (lag on adj_close / close ratio)
      7. Quant Risk Flags: zero-volume illiquidity & extreme >50% intraday move

    Note: rolling_20d, cum_window, and seq_window share (ticker, exchange_code) + trade_date,
    allowing Catalyst to execute them in a single Sort + Window pass.
    """
    rolling_20d = Window.partitionBy("ticker", "exchange_code").orderBy("trade_date").rowsBetween(-19, 0)
    cum_window = Window.partitionBy("ticker", "exchange_code").orderBy("trade_date").rowsBetween(Window.unboundedPreceding, 0)
    seq_window = Window.partitionBy("ticker", "exchange_code").orderBy("trade_date")

    adj_ratio = F.col("adj_close_price") / F.col("close_price")
    prev_adj_ratio = F.lag(adj_ratio).over(seq_window)

    return (
        clean_df
        .withColumn("daily_profit", F.col("close_price") - F.col("open_price"))
        .withColumn("daily_return_pct", ((F.col("close_price") - F.col("open_price")) / F.col("open_price")) * 100.0)
        .withColumn("intraday_range", F.col("high_price") - F.col("low_price"))
        .withColumn("intraday_volatility_pct", ((F.col("high_price") - F.col("low_price")) / F.col("open_price")) * 100.0)
        .withColumn("dollar_volume", F.col("close_price") * F.col("volume"))
        .withColumn("sma_20", F.avg("close_price").over(rolling_20d))
        .withColumn(
            "trend_signal",
            F.when(F.col("close_price") >= F.col("sma_20"), F.lit("ABOVE_SMA20")).otherwise(F.lit("BELOW_SMA20")),
        )
        .withColumn("running_peak_close", F.max("close_price").over(cum_window))
        .withColumn(
            "drawdown_pct",
            ((F.col("close_price") - F.col("running_peak_close")) / F.col("running_peak_close")) * 100.0,
        )
        .withColumn(
            "is_corp_action_flag",
            F.when(
                prev_adj_ratio.isNotNull() & (prev_adj_ratio > 0.0),
                F.abs((adj_ratio - prev_adj_ratio) / prev_adj_ratio) > 0.05,
            ).otherwise(F.lit(False)),
        )
        .withColumn("is_extreme_move_flag", F.abs(F.col("daily_return_pct")) > 50.0)
        .withColumn("is_zero_volume_flag", F.col("volume") == 0)
        .withColumn("year", F.year("trade_date"))
    )


def build_and_save_star_schema(spark: SparkSession, enriched_df: DataFrame) -> None:
    """
    Persist Star Schema (Requirement 1a + 1g) in Snappy Parquet:
      - dim_exchange
      - dim_ticker
      - dim_date
      - fact_daily_stock_prices (partitioned by exchange_code, year)
    """
    dim_exchange = spark.createDataFrame(
        [
            (1, "NASDAQ", "NASDAQ Stock Market", "USA", "NASDAQ 1962-2024.csv"),
            (2, "NYSE", "New York Stock Exchange", "USA", "NYSE 1962-2024.csv"),
            (3, "NYSE A", "NYSE American", "USA", "NYSE A 1973-2024.csv"),
            (4, "OTC", "Over-the-Counter Markets", "USA", "OTC 1972-2024.csv"),
        ],
        ["exchange_id", "exchange_code", "exchange_name", "country", "source_file"],
    )

    dim_exchange.write.mode("overwrite").parquet(str(WAREHOUSE_DIR / "dim_exchange"))

    (
        enriched_df
        .repartition("exchange_code", "year")
        .write
        .mode("overwrite")
        .partitionBy("exchange_code", "year")
        .parquet(str(WAREHOUSE_DIR / "fact_daily_stock_prices"))
    )

    fact_parquet = spark.read.parquet(str(WAREHOUSE_DIR / "fact_daily_stock_prices"))

    dim_ticker = (
        fact_parquet.select("ticker", "exchange_code", "trade_date")
        .groupBy("ticker")
        .agg(
            F.countDistinct("exchange_code").cast("INT").alias("exchange_count"),
            F.min("trade_date").alias("first_trade_date"),
            F.max("trade_date").alias("last_trade_date"),
        )
        .withColumn("ticker_id", F.monotonically_increasing_id())
        .select("ticker_id", "ticker", "exchange_count", "first_trade_date", "last_trade_date")
    )

    dim_date = (
        fact_parquet.select("trade_date")
        .distinct()
        .withColumn("date_key", F.date_format("trade_date", "yyyyMMdd").cast("INT"))
        .withColumn("year", F.year("trade_date").cast("SMALLINT"))
        .withColumn("quarter", F.quarter("trade_date").cast("TINYINT"))
        .withColumn("month", F.month("trade_date").cast("TINYINT"))
        .withColumn("day_of_week", F.dayofweek("trade_date").cast("TINYINT"))
        .select("date_key", "trade_date", "year", "quarter", "month", "day_of_week")
    )

    dim_ticker.write.mode("overwrite").parquet(str(WAREHOUSE_DIR / "dim_ticker"))
    dim_date.write.mode("overwrite").parquet(str(WAREHOUSE_DIR / "dim_date"))


def query_above_avg_profit_dates(fact_df: DataFrame, ticker_symbol: str) -> DataFrame:
    """
    Analytical Query 2(a):
    Given a Ticker as input, for each individual exchange retrieve the date(s) on which
    it had profits more than the exchange's average profit for that ticker.
    Uses a single-pass Window aggregation (no self-join).
    """
    exchange_window = Window.partitionBy("exchange_code")

    return (
        fact_df
        .filter(F.col("ticker") == F.lit(ticker_symbol.strip().upper()))
        .select("exchange_code", "trade_date", "open_price", "close_price", "daily_profit")
        .withColumn("avg_exchange_profit", F.avg("daily_profit").over(exchange_window))
        .filter(F.col("daily_profit") > F.col("avg_exchange_profit"))
        .withColumn("profit_above_avg", F.col("daily_profit") - F.col("avg_exchange_profit"))
        .orderBy("exchange_code", "trade_date")
    )


def query_multi_exchange_highest_volume(fact_df: DataFrame) -> DataFrame:
    """
    Analytical Query 2(b):
    Find all tickers present in at least 2 exchanges, aggregate total volume per exchange,
    and identify highest_vol_exchange.
    Output schema:
      ticker, NASDAQ_Volumne, NYSE_Volume, NYSE_A_Volume, OTC_Volume, highest_vol_exchange
    """
    per_ticker_exchange = (
        fact_df
        .select("ticker", "exchange_code", "volume")
        .groupBy("ticker", "exchange_code")
        .agg(F.sum("volume").cast("BIGINT").alias("total_volume"))
    )

    pivoted_df = (
        per_ticker_exchange
        .groupBy("ticker")
        .agg(
            F.countDistinct("exchange_code").alias("exchange_count"),
            F.coalesce(F.sum(F.when(F.col("exchange_code") == "NASDAQ", F.col("total_volume"))), F.lit(0)).alias("NASDAQ_Volumne"),
            F.coalesce(F.sum(F.when(F.col("exchange_code") == "NYSE", F.col("total_volume"))), F.lit(0)).alias("NYSE_Volume"),
            F.coalesce(F.sum(F.when(F.col("exchange_code") == "NYSE A", F.col("total_volume"))), F.lit(0)).alias("NYSE_A_Volume"),
            F.coalesce(F.sum(F.when(F.col("exchange_code") == "OTC", F.col("total_volume"))), F.lit(0)).alias("OTC_Volume"),
        )
        .filter(F.col("exchange_count") >= 2)
    )

    max_vol = F.greatest("NASDAQ_Volumne", "NYSE_Volume", "NYSE_A_Volume", "OTC_Volume")

    return (
        pivoted_df
        .withColumn(
            "highest_vol_exchange",
            F.when(F.col("NASDAQ_Volumne") == max_vol, F.lit("NASDAQ"))
            .when(F.col("NYSE_Volume") == max_vol, F.lit("NYSE"))
            .when(F.col("NYSE_A_Volume") == max_vol, F.lit("NYSE A"))
            .otherwise(F.lit("OTC")),
        )
        .select(
            "ticker",
            "NASDAQ_Volumne",
            "NYSE_Volume",
            "NYSE_A_Volume",
            "OTC_Volume",
            "highest_vol_exchange",
        )
        .orderBy("ticker")
    )


def run_optimization_benchmark(spark: SparkSession, fact_df: DataFrame, ticker_symbol: str) -> DataFrame:
    """
    Requirement 1(g): Empirical Before-vs-After Benchmark + Catalyst Explain Plan.
      - Benchmark A: Naive inferSchema=True + 9 separate column scans vs Explicit Schema + 1-pass agg (on NYSE A CSV)
      - Benchmark B: Naive Self-Join vs Single-Pass Window for Query 2(a) on full 24.7M-row Parquet
      - Catalyst Explain: Shows PartitionFilters & PushedFilters on Parquet warehouse
    """
    bench_csv = str(BASE_DIR / "NYSE A 1973-2024.csv")

    # Benchmark A: Naive inferSchema + multi-scan vs Explicit Schema + single-pass agg
    t_naive_a = time.perf_counter()
    naive_df = spark.read.option("header", "true").option("inferSchema", "true").csv(bench_csv)
    _ = [naive_df.filter(F.col(c).isNotNull()).count() for c in naive_df.columns]
    naive_a_sec = time.perf_counter() - t_naive_a

    t_opt_a = time.perf_counter()
    opt_df = spark.read.option("header", "true").schema(RAW_SCHEMA).csv(bench_csv)
    _ = opt_df.agg(*[F.sum(F.when(F.col(c).isNotNull(), 1).otherwise(0)).alias(c) for c in opt_df.columns]).collect()
    opt_a_sec = time.perf_counter() - t_opt_a

    # Benchmark B: Naive groupBy + join vs Single-Pass Window on clean Parquet
    ticker_upper = ticker_symbol.strip().upper()
    t_naive_b = time.perf_counter()
    base_t = fact_df.filter(F.col("ticker") == ticker_upper).select("exchange_code", "trade_date", "daily_profit")
    avg_t = base_t.groupBy("exchange_code").agg(F.avg("daily_profit").alias("avg_p"))
    _ = base_t.join(avg_t, "exchange_code").filter(F.col("daily_profit") > F.col("avg_p")).count()
    naive_b_sec = time.perf_counter() - t_naive_b

    t_opt_b = time.perf_counter()
    _ = query_above_avg_profit_dates(fact_df, ticker_upper).count()
    opt_b_sec = time.perf_counter() - t_opt_b

    bench_rows = [
        ("A. CSV Profiling (NYSE A 1.02M rows)", "inferSchema + 9 scans", round(naive_a_sec, 3), "Explicit Schema + 1-pass agg", round(opt_a_sec, 3), round(naive_a_sec / max(opt_a_sec, 1e-6), 2)),
        ("B. Query 2a (Full 24.7M Parquet)", "groupBy + Self-Join", round(naive_b_sec, 3), "Single-Pass Window + Pruning", round(opt_b_sec, 3), round(naive_b_sec / max(opt_b_sec, 1e-6), 2)),
    ]
    bench_df = spark.createDataFrame(
        bench_rows,
        ["workload", "naive_approach", "naive_sec", "optimized_approach", "optimized_sec", "speedup_x"],
    )

    print("\n[1(g)] Before vs. After Optimization Benchmark:")
    bench_df.show(truncate=False)

    print("[1(g)] Catalyst Physical Plan (Partition Pruning Proof for NASDAQ, year=2024):")
    pruned_query = (
        fact_df
        .filter((F.col("exchange_code") == "NASDAQ") & (F.col("year") == 2024))
        .select("trade_date", "ticker", "close_price", "daily_profit")
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        pruned_query.explain("formatted")
    plan_lines = [line for line in buf.getvalue().splitlines() if any(k in line for k in ("Scan parquet", "PartitionFilters", "PushedFilters", "ReadSchema"))][:6]
    for line in plan_lines:
        print(" ", line)

    return bench_df


def generate_charts(
    exch_clean_df: DataFrame,
    exch_stats_df: DataFrame,
    fact_df: DataFrame,
    ticker_symbol: str,
) -> list[Path]:
    """
    Generate executive PNG charts from tiny Spark aggregates using matplotlib (zero pandas).
    """
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed; skipping chart generation.")
        return []

    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    saved: list[Path] = []

    # 1. Cleanliness % by Exchange
    clean_rows = exch_clean_df.orderBy("exchange_code").collect()
    exchanges = [r["exchange_code"] for r in clean_rows]
    clean_pcts = [float(r["cleanliness_pct"]) for r in clean_rows]

    fig, ax = plt.subplots(figsize=(8, 4.5))
    bars = ax.bar(exchanges, clean_pcts, color=["#2563eb", "#16a34a", "#d97706", "#7c3aed"])
    ax.set_ylim(88, 101)
    ax.set_ylabel("Data Cleanliness (%)")
    ax.set_title("Data Cleanliness Percentage by Exchange (25.86M Source Rows)")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    for bar, pct in zip(bars, clean_pcts):
        ax.text(bar.get_x() + bar.get_width() / 2, pct + 0.25, f"{pct:.2f}%", ha="center", va="bottom", fontweight="bold")
    fig.tight_layout()
    p1 = CHARTS_DIR / "chart_1_cleanliness_by_exchange.png"
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    saved.append(p1)

    # 2. Risk vs. Return Profile by Exchange
    stat_rows = exch_stats_df.orderBy("exchange_code").collect()
    s_exch = [r["exchange_code"] for r in stat_rows]
    returns = [float(r["avg_daily_return_pct"]) for r in stat_rows]
    vols = [float(r["avg_intraday_volatility_pct"]) for r in stat_rows]

    fig, ax1 = plt.subplots(figsize=(8.5, 4.5))
    x = list(range(len(s_exch)))
    w = 0.36
    ax1.bar([i - w / 2 for i in x], returns, width=w, label="Avg Daily Return (%)", color="#0ea5e9")
    ax1.bar([i + w / 2 for i in x], vols, width=w, label="Avg Intraday Volatility (%)", color="#f97316")
    ax1.set_xticks(x)
    ax1.set_xticklabels(s_exch)
    ax1.set_ylabel("Percentage (%)")
    ax1.set_title("Industry Return vs. Intraday Volatility by Exchange")
    ax1.legend()
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    p2 = CHARTS_DIR / "chart_2_risk_return_by_exchange.png"
    fig.savefig(p2, dpi=150)
    plt.close(fig)
    saved.append(p2)

    # 3. Ticker Close, 20-Day SMA & Above-Average Profit Days (last 250 trading days)
    ticker_upper = ticker_symbol.strip().upper()
    exch_win = Window.partitionBy("exchange_code")
    ts_rows = (
        fact_df
        .filter(F.col("ticker") == ticker_upper)
        .select("exchange_code", "trade_date", "close_price", "sma_20", "daily_profit")
        .withColumn("avg_profit", F.avg("daily_profit").over(exch_win))
        .orderBy(F.desc("trade_date"))
        .limit(250)
        .orderBy("trade_date")
        .collect()
    )
    if ts_rows:
        dates = [r["trade_date"] for r in ts_rows]
        closes = [float(r["close_price"]) for r in ts_rows]
        smas = [float(r["sma_20"]) for r in ts_rows]
        above_d = [r["trade_date"] for r in ts_rows if r["daily_profit"] > r["avg_profit"]]
        above_c = [float(r["close_price"]) for r in ts_rows if r["daily_profit"] > r["avg_profit"]]

        fig, ax = plt.subplots(figsize=(10, 4.8))
        ax.plot(dates, closes, label=f"{ticker_upper} Close Price", color="#1e293b", linewidth=1.4)
        ax.plot(dates, smas, label="20-Day SMA", color="#2563eb", linestyle="--", linewidth=1.3)
        ax.scatter(above_d, above_c, color="#16a34a", s=22, zorder=5, label="Above-Avg Profit Day")
        ax.set_title(f"{ticker_upper}: Close Price, 20-Day SMA & Above-Average Profit Days (Recent 250 Trading Days)")
        ax.set_ylabel("Price ($)")
        ax.legend()
        ax.grid(alpha=0.35)
        fig.autofmt_xdate()
        fig.tight_layout()
        p3 = CHARTS_DIR / f"chart_3_{ticker_upper}_sma_profits.png"
        fig.savefig(p3, dpi=150)
        plt.close(fig)
        saved.append(p3)

    return saved


def write_single_csv(df: DataFrame, target_dir: Path) -> None:
    """Write a PySpark DataFrame as a single CSV directory with header."""
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(str(target_dir))


def run_pipeline(ticker_input: str) -> None:
    t0 = time.perf_counter()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()
    try:
        print("=" * 72)
        print("1. RAW INGESTION & SINGLE-PASS FILL RATE + AUDIT PROFILING")
        print("=" * 72)
        parsed_df = load_and_parse_raw(spark)

        # Pass 1: Single scan across all 4 CSVs -> Fill Rate (1b) + Audit breakdown (1c/1d)
        fill_rate_df, audit = profile_raw_in_single_pass(spark, parsed_df)
        print("\n[1(b)] Fill Rate Report (All Columns):")
        fill_rate_df.show(truncate=False)
        write_single_csv(fill_rate_df, REPORTS_DIR / "fill_rate_report")

        # Pass 2a: Write Quarantine (Dead-Letter) Parquet table for rejected rows
        print("\n[1(c)-(d)] Writing Medallion Quarantine Table (quarantine_bad_records)...")
        quarantine_summary_df = build_quarantine_table(parsed_df)
        quarantine_summary_df.show(truncate=False)
        write_single_csv(quarantine_summary_df, REPORTS_DIR / "quarantine_summary")

        # Pass 2b: Clean (1c/1d) -> Enrich Quant Industry Metrics (1f) -> Write Star Schema Parquet (1a/1g)
        print("\n[1(c)-(f)] Cleaning, Deduplicating, Enriching & Writing Star Schema Parquet...")
        preds = validation_predicates()
        clean_df = (
            parsed_df
            .filter(preds["all_valid"])
            .select(
                "trade_date",
                "ticker",
                "exchange_code",
                "open_price",
                "high_price",
                "low_price",
                "close_price",
                "adj_close_price",
                "volume",
            )
            .dropDuplicates(["trade_date", "ticker", "exchange_code"])
        )
        enriched_df = enrich_industry_metrics(clean_df)
        build_and_save_star_schema(spark, enriched_df)

        # Pass 3: Read clean Parquet warehouse (columnar pruning + Snappy)
        fact_df = spark.read.parquet(str(WAREHOUSE_DIR / "fact_daily_stock_prices"))

        exch_stats_df = (
            fact_df.groupBy("exchange_code")
            .agg(
                F.count(F.lit(1)).alias("clean_count"),
                F.round(F.avg("daily_return_pct"), 4).alias("avg_daily_return_pct"),
                F.round(F.avg("intraday_volatility_pct"), 4).alias("avg_intraday_volatility_pct"),
                F.round(F.min("drawdown_pct"), 2).alias("worst_drawdown_pct"),
                F.sum(F.when(F.col("is_corp_action_flag"), 1).otherwise(0)).alias("corp_action_events"),
                F.sum(F.when(F.col("is_extreme_move_flag"), 1).otherwise(0)).alias("extreme_move_days_gt50pct"),
                F.sum(F.when(F.col("is_zero_volume_flag"), 1).otherwise(0)).alias("zero_volume_days"),
            )
            .orderBy("exchange_code")
        )
        exch_rows = exch_stats_df.collect()
        post_cleaning_count = sum(int(r["clean_count"]) for r in exch_rows)
        duplicates_removed = audit["post_logical_pre_dedup"] - post_cleaning_count
        cleanliness_pct = (post_cleaning_count / audit["source_count"]) * 100.0 if audit["source_count"] > 0 else 0.0

        print("\n[1(c)-(e)] Cleaning & Cleanliness Audit Summary:")
        print(f"  Source records             : {audit['source_count']:,}")
        print(f"  Post-structural (1c)       : {audit['post_structural_count']:,} (dropped {audit['structural_dropped']:,})")
        print(f"  Logical rejections (1d)    :")
        print(f"    - Out-of-range dates     : {audit['bad_date_range']:,}")
        print(f"    - Non-positive prices<=0 : {audit['non_positive_price']:,}")
        print(f"    - Negative volume < 0    : {audit['negative_volume']:,}")
        print(f"    - OHLC inconsistency     : {audit['ohlc_inconsistent']:,}")
        print(f"    - Duplicates removed     : {duplicates_removed:,}")
        print(f"  Post-cleaning count        : {post_cleaning_count:,}")
        print(f"  Data Cleanliness % (1e)    : {cleanliness_pct:.4f}%")

        exch_cleanliness_rows = [
            (
                r["exchange_code"],
                audit["per_exchange_source"].get(r["exchange_code"], 0),
                int(r["clean_count"]),
                round((int(r["clean_count"]) / audit["per_exchange_source"][r["exchange_code"]]) * 100.0, 4),
            )
            for r in exch_rows
        ]
        exch_clean_schema = StructType([
            StructField("exchange_code", StringType(), False),
            StructField("source_count", LongType(), False),
            StructField("clean_count", LongType(), False),
            StructField("cleanliness_pct", DoubleType(), False),
        ])
        exch_clean_df = spark.createDataFrame(exch_cleanliness_rows, schema=exch_clean_schema).orderBy("exchange_code")
        print("\nPer-Exchange Cleanliness Breakdown:")
        exch_clean_df.show(truncate=False)
        write_single_csv(exch_clean_df, REPORTS_DIR / "exchange_cleanliness_summary")

        print("\n[1(f)] Industry Quant Risk & Return Summary by Exchange:")
        exch_stats_df.show(truncate=False)
        write_single_csv(exch_stats_df, REPORTS_DIR / "industry_risk_summary")

        # Requirement 1(g): Before vs After Optimization Benchmark + Catalyst Explain
        bench_df = run_optimization_benchmark(spark, fact_df, ticker_input)
        write_single_csv(bench_df, REPORTS_DIR / "optimization_benchmark")

        # Query 2(a): Above-average profit dates for input Ticker
        print(f"\n[2(a)] Above-Average Profit Dates by Exchange for Ticker = '{ticker_input.upper()}':")
        profit_dates_df = query_above_avg_profit_dates(fact_df, ticker_input).persist(StorageLevel.MEMORY_AND_DISK)
        profit_summary_df = (
            profit_dates_df.groupBy("exchange_code")
            .agg(
                F.count(F.lit(1)).alias("above_avg_profit_days"),
                F.round(F.first("avg_exchange_profit"), 4).alias("avg_exchange_profit"),
                F.round(F.max("daily_profit"), 4).alias("max_daily_profit"),
                F.min("trade_date").alias("earliest_above_avg_date"),
                F.max("trade_date").alias("latest_above_avg_date"),
            )
            .orderBy("exchange_code")
        )
        profit_summary_df.show(truncate=False)
        profit_dates_df.show(15, truncate=False)
        write_single_csv(profit_dates_df, REPORTS_DIR / f"above_avg_profit_dates_{ticker_input.upper()}")
        profit_dates_df.unpersist()

        # Query 2(b): Multi-exchange volume comparison (>= 2 exchanges)
        print("\n[2(b)] Multi-Exchange Volume Comparison (>= 2 Exchanges) & Highest Volume Exchange:")
        multi_vol_df = query_multi_exchange_highest_volume(fact_df).persist(StorageLevel.MEMORY_AND_DISK)
        multi_count = multi_vol_df.count()
        print(f"Total tickers present in >= 2 exchanges: {multi_count:,}")
        multi_vol_df.show(25, truncate=False)
        multi_vol_df.write.mode("overwrite").parquet(str(WAREHOUSE_DIR / "agg_multi_exchange_volume"))
        write_single_csv(multi_vol_df, REPORTS_DIR / "multi_exchange_highest_volume")
        multi_vol_df.unpersist()

        # Generate Executive Charts (zero pandas)
        chart_paths = generate_charts(exch_clean_df, exch_stats_df, fact_df, ticker_input)
        if chart_paths:
            print("\nGenerated Executive Charts:")
            for p in chart_paths:
                print(f"  - {p}")

        elapsed = time.perf_counter() - t0
        print(f"\nPipeline completed successfully in {elapsed:.2f}s.")
        print(f"Star Schema Parquet Warehouse : {WAREHOUSE_DIR}")
        print(f"CSV Reports                   : {REPORTS_DIR}")
        print(f"Charts                        : {CHARTS_DIR}")
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Optimized PySpark Stock Market ETL & Analytics Pipeline")
    parser.add_argument(
        "--ticker",
        default="A",
        help="Ticker symbol for Query 2(a) above-average profit dates (default: A)",
    )
    args = parser.parse_args()
    run_pipeline(args.ticker)


if __name__ == "__main__":
    main()
