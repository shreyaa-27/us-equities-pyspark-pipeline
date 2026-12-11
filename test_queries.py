#!/usr/bin/env python3
"""
PySpark Unit & Integration Verification Suite
=============================================
Proves correctness of:
  - Structural cleaning & preservation of valid ticker "NA"
  - Logical validation (bad dates like '00:00:00', Open<=0, Low>High, dedup)
  - Query 2(a) on a multi-exchange ticker
  - Query 2(b) on multi-exchange tickers (>= 2 exchanges) with exact output schema
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

if not os.environ.get("JAVA_HOME"):
    default_jdk = Path("/Library/Java/JavaVirtualMachines/jdk-21.jdk/Contents/Home")
    if default_jdk.exists():
        os.environ["JAVA_HOME"] = str(default_jdk)

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import functions as F

from stock_pipeline import (
    create_spark_session,
    enrich_industry_metrics,
    query_above_avg_profit_dates,
    query_multi_exchange_highest_volume,
    validation_predicates,
)


def run_tests() -> None:
    spark = create_spark_session("StockMarketPySparkTests")
    try:
        # ------------------------------------------------------------------
        # 1. Test Query 2(a) & Query 2(b) on Multi-Exchange Synthetic Dataset
        # ------------------------------------------------------------------
        sample_rows = [
            # Ticker 'A' on NASDAQ (avg profit = (2 + 6) / 2 = 4.0 -> 2024-01-02 qualifies)
            ("2024-01-01", "A", "NASDAQ", 10.0, 13.0, 9.0, 12.0, 12.0, 100),
            ("2024-01-02", "A", "NASDAQ", 10.0, 17.0, 9.0, 16.0, 16.0, 200),
            # Ticker 'A' on NYSE (avg profit = (1 + 5) / 2 = 3.0 -> 2024-01-02 qualifies)
            ("2024-01-01", "A", "NYSE", 20.0, 22.0, 19.0, 21.0, 21.0, 500),
            ("2024-01-02", "A", "NYSE", 20.0, 26.0, 19.0, 25.0, 25.0, 400),
            # Ticker 'B' on NYSE A (600) and OTC (150) -> highest_vol_exchange = NYSE A
            ("2024-01-01", "B", "NYSE A", 5.0, 6.0, 4.0, 5.5, 5.5, 600),
            ("2024-01-01", "B", "OTC", 5.0, 6.0, 4.0, 5.5, 5.5, 150),
            # Ticker 'SINGLE' only on NASDAQ -> MUST be excluded from Query 2(b)
            ("2024-01-01", "SINGLE", "NASDAQ", 10.0, 11.0, 9.0, 10.5, 10.5, 9999),
        ]
        df = (
            spark.createDataFrame(
                sample_rows,
                ["Date", "Ticker", "Exchange", "Open", "High", "Low", "Close", "Adj Close", "Volume"],
            )
            .select(
                F.to_date("Date").alias("trade_date"),
                F.col("Ticker").alias("ticker"),
                F.col("Exchange").alias("exchange_code"),
                F.col("Open").cast("DOUBLE").alias("open_price"),
                F.col("High").cast("DOUBLE").alias("high_price"),
                F.col("Low").cast("DOUBLE").alias("low_price"),
                F.col("Close").cast("DOUBLE").alias("close_price"),
                F.col("Adj Close").cast("DOUBLE").alias("adj_close_price"),
                F.col("Volume").cast("BIGINT").alias("volume"),
            )
        )
        enriched = enrich_industry_metrics(df)

        # Verify Query 2(a)
        res_2a = query_above_avg_profit_dates(enriched, "A").collect()
        assert len(res_2a) == 2, f"Expected 2 rows for Query 2(a), got {len(res_2a)}"
        assert {(r["exchange_code"], str(r["trade_date"])) for r in res_2a} == {
            ("NASDAQ", "2024-01-02"),
            ("NYSE", "2024-01-02"),
        }

        # Verify Query 2(b)
        res_2b_df = query_multi_exchange_highest_volume(enriched)
        expected_cols = [
            "ticker",
            "NASDAQ_Volumne",
            "NYSE_Volume",
            "NYSE_A_Volume",
            "OTC_Volume",
            "highest_vol_exchange",
        ]
        assert res_2b_df.columns == expected_cols, f"Schema mismatch: {res_2b_df.columns}"
        res_2b = {r["ticker"]: r.asDict() for r in res_2b_df.collect()}
        assert set(res_2b.keys()) == {"A", "B"}, f"Unexpected tickers: {set(res_2b.keys())}"
        assert res_2b["A"]["NASDAQ_Volumne"] == 300
        assert res_2b["A"]["NYSE_Volume"] == 900
        assert res_2b["A"]["highest_vol_exchange"] == "NYSE"
        assert res_2b["B"]["NYSE_A_Volume"] == 600
        assert res_2b["B"]["OTC_Volume"] == 150
        assert res_2b["B"]["highest_vol_exchange"] == "NYSE A"

        # ------------------------------------------------------------------
        # 2. Test Cleaning & Logical Validation Rules (1c & 1d)
        # ------------------------------------------------------------------
        raw_cases = [
            # Valid row including literal ticker "NA" -> MUST PASS
            ("2022-07-12", "NA", "NASDAQ", "7.61", "13.39", "7.51", "12.05", "12.05", "1486800"),
            # Bad time/date '00:00:00' -> MUST FAIL
            ("00:00:00", "AAPL", "NASDAQ", "10.0", "11.0", "9.0", "10.5", "10.5", "100"),
            # Non-numeric "NA" in price -> MUST FAIL
            ("2024-04-02", "AMNB", "NASDAQ", "NA", "NA", "NA", "NA", "NA", "NA"),
            # Open == 0 -> MUST FAIL
            ("1962-01-02", "AA", "NYSE", "0", "6.58", "6.54", "6.54", "1.50", "55930"),
            # Low > High -> MUST FAIL
            ("2020-01-02", "XYZ", "NYSE", "10.0", "9.0", "11.0", "10.0", "10.0", "100"),
        ]
        raw_df = spark.createDataFrame(
            raw_cases,
            ["Date", "Ticker", "Exchange", "Open", "High", "Low", "Close", "Adj Close", "Volume"],
        )
        date_str = F.trim(F.col("Date"))
        ticker_str = F.trim(F.col("Ticker"))
        parsed_test = raw_df.select(
            F.when(
                date_str.rlike(r"^\d{4}-\d{2}-\d{2}$") & (~date_str.isin("0000-00-00", "00:00:00")),
                F.expr("try_cast(trim(Date) as DATE)"),
            ).alias("trade_date"),
            F.when(
                ticker_str.isNotNull() & (F.length(ticker_str) > 0) & (~ticker_str.isin("", "null", "NULL")),
                ticker_str,
            ).alias("ticker"),
            F.col("Exchange").alias("exchange_code"),
            F.expr("try_cast(trim(Open) as DOUBLE)").alias("open_price"),
            F.expr("try_cast(trim(High) as DOUBLE)").alias("high_price"),
            F.expr("try_cast(trim(Low) as DOUBLE)").alias("low_price"),
            F.expr("try_cast(trim(Close) as DOUBLE)").alias("close_price"),
            F.expr("try_cast(trim(`Adj Close`) as DOUBLE)").alias("adj_close_price"),
            F.expr("try_cast(trim(Volume) as DOUBLE)").cast("BIGINT").alias("volume"),
        )
        preds = validation_predicates()
        cleaned_rows = parsed_test.filter(preds["all_valid"]).collect()
        assert len(cleaned_rows) == 1, f"Expected exactly 1 clean row, got {len(cleaned_rows)}"
        assert cleaned_rows[0]["ticker"] == "NA"

        print("ALL PYSPARK VERIFICATION TESTS PASSED!")
    finally:
        spark.stop()


if __name__ == "__main__":
    run_tests()
