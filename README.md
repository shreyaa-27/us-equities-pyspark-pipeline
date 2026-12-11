# US Equities Multi-Exchange PySpark Data Engineering Assignment

- **GitHub Repository:** https://github.com/shreyaa-27/us-equities-pyspark-pipeline
- **Open in Google Colab:** https://colab.research.google.com/github/shreyaa-27/us-equities-pyspark-pipeline/blob/main/stock_market_assignment.ipynb
- **Final PDF Report:** [US_Equities_PySpark_Assignment_Report.pdf](US_Equities_PySpark_Assignment_Report.pdf)

Complete, production-grade PySpark implementation (zero `pandas`) covering Medallion data modeling, fill-rate profiling, dead-letter quarantine, logical validation, cleanliness auditing, quant financial engineering, empirical optimization benchmarks, executive visualizations, and analytical queries over 25.86M stock records (`NASDAQ`, `NYSE`, `NYSE A`, `OTC`).

---

## Project Deliverables

1. **Google Colab Notebook (with Executed Outputs & Embedded Charts)**
   - [stock_market_assignment.ipynb](file:///Users/shreyaa/Downloads/archive%20(1)/stock_market_assignment.ipynb) — Colab-ready notebook with `#@param` widgets, verified cell outputs, and 3 embedded `matplotlib` charts.
2. **Data Model & Attribute Dictionary (`1a`)**
   - [data_model.drawio](file:///Users/shreyaa/Downloads/archive%20(1)/data_model.drawio) — Validated Star Schema + Quarantine ER diagram (`dim_exchange`, `dim_ticker`, `dim_date`, `fact_daily_stock_prices`, `agg_multi_exchange_volume`, `quarantine_bad_records`).
   - [data_model.svg](file:///Users/shreyaa/Downloads/archive%20(1)/data_model.svg) — Ready-to-view vector diagram.
   - [DATA_MODEL.md](file:///Users/shreyaa/Downloads/archive%20(1)/DATA_MODEL.md) — Table relationships and complete column-by-column attribute dictionary.
3. **Standalone PySpark Pipeline & Tests**
   - [stock_pipeline.py](file:///Users/shreyaa/Downloads/archive%20(1)/stock_pipeline.py) — CLI pipeline (`--ticker <SYMBOL>`).
   - [test_queries.py](file:///Users/shreyaa/Downloads/archive%20(1)/test_queries.py) — PySpark verification suite (`ALL PYSPARK VERIFICATION TESTS PASSED!`).
4. **Generated Outputs (`output/`)**
   - `output/warehouse/` — Snappy Parquet Star Schema (`dim_exchange`, `dim_ticker`, `dim_date`, partitioned `fact_daily_stock_prices`, `agg_multi_exchange_volume`) + `quarantine_bad_records` dead-letter table.
   - `output/reports/` — `fill_rate_report`, `quarantine_summary`, `exchange_cleanliness_summary`, `industry_risk_summary`, `optimization_benchmark`, `above_avg_profit_dates_AAPL`, `multi_exchange_highest_volume`.
   - `output/charts/` — `chart_1_cleanliness_by_exchange.png`, `chart_2_risk_return_by_exchange.png`, `chart_3_AAPL_sma_profits.png`.

---

## Key Observed Results (25,857,328 Source Rows)

- **Fill Rate (`1b`)**:
  - `Date`, `Ticker`, `Exchange`: **100.0000%** (`25,857,328 / 25,857,328`)
  - `Open`, `High`, `Low`, `Close`, `Volume`: **99.985961%** (`3,630` dirty `"NA"`/`"null"` entries)
  - `Adj Close`: **99.985958%** (`3,631` dirty entries)
  - *Critical data catch*: Literal `"NA"` is a real NASDAQ ticker (*Nano Labs Ltd.*, 470 rows) and is preserved while `"NA"` in numeric columns is quarantined.
- **Quarantine, Cleaning & Cleanliness (`1c`–`1e`)**:
  - `1,119,435` rejected records routed to `quarantine_bad_records` with `rejection_reason` (`NON_POSITIVE_PRICE`: `1,115,581`; `STRUCTURAL_INVALID`: `3,631`; `OHLC_INCONSISTENCY`: `223`).
  - Post-cleaning count: **`24,737,893`** → **Overall Data Cleanliness: `95.6707%`** (`NASDAQ`: `96.9160%`, `NYSE`: `93.6735%`, `NYSE A`: `95.2054%`, `OTC`: `98.7827%`).
- **Quant Industry Metrics (`1f`)**:
  - Added `daily_profit`, `daily_return_pct`, `intraday_range`, `intraday_volatility_pct`, `dollar_volume`, `sma_20` + `trend_signal`, `running_peak_close` + `drawdown_pct`, corporate-action/split discontinuity detector (`is_corp_action_flag`: 1,929 events detected), and risk flags (`is_extreme_move_flag`, `is_zero_volume_flag`).
- **Empirical Optimization Benchmarks (`1g`)**:
  - CSV Profiling (`NYSE A 1.02M rows`): `1.978s` (`inferSchema + 9 scans`) → **`0.405s`** (`Explicit Schema + 1-pass agg`) — **`4.89x` speedup**.
  - Query `2(a)` (24.7M-row Parquet): `0.795s` (`groupBy + Self-Join`) → **`0.369s`** (`Single-Pass Window + Partition Pruning`) — **`2.16x` speedup**.
  - Catalyst `.explain("formatted")` confirms `PartitionFilters` on `(exchange_code, year)` and Parquet `ReadSchema` column pruning.
- **Analytical Queries (`2a` & `2b`)**:
  - **`2(a)` (`AAPL`)**: `2,697` days on `NASDAQ` exceeded average daily profit (`$0.0135`, max `$10.16`).
  - **`2(b)`**: Implements exact output schema `ticker, NASDAQ_Volumne, NYSE_Volume, NYSE_A_Volume, OTC_Volume, highest_vol_exchange`. Zero tickers overlap across `>= 2` exchanges in the 4 raw CSVs (6,291 distinct tickers total); verified with multi-exchange test data in `test_queries.py` and the Colab notebook.

---

## How to Run

```bash
# Run full pipeline (pass any ticker symbol for Query 2a)
".venv/bin/python" stock_pipeline.py --ticker AAPL

# Run PySpark verification unit tests
".venv/bin/python" test_queries.py
```
