# US Equities Multi-Exchange Data Model & Attribute Dictionary

This document accompanies [data_model.drawio](file:///Users/shreyaa/Downloads/archive%20(1)/data_model.drawio) (which can be opened in [diagrams.net / draw.io](https://app.diagrams.net/)) and fulfills **Requirement (a)**: generating a normalized Star Schema data model, describing relationships between tables, and documenting every attribute.

---

## 1. Architecture Overview (Star Schema)

The four raw CSV source files (`NASDAQ 1962-2024.csv`, `NYSE 1962-2024.csv`, `NYSE A 1973-2024.csv`, `OTC 1972-2024.csv`) share an identical 9-column denormalized structure (`Date, Ticker, Exchange, Open, High, Low, Close, Adj Close, Volume`).

To optimize storage, enforce integrity, and support fast analytical queries in PySpark, the cleaned dataset is modeled as a **Star Schema**:

- **Dimensions**:
  - `dim_exchange` — Reference table of stock exchanges
  - `dim_ticker` — Master list of stock ticker symbols with cross-exchange presence metadata
  - `dim_date` — Calendar date hierarchy for time-series slicing
- **Core Fact Table**:
  - `fact_daily_stock_prices` — Daily OHLCV trading records plus derived industry metrics, partitioned by `exchange_code` and `year` in Parquet
- **Analytical Mart**:
  - `agg_multi_exchange_volume` — Pre-aggregated volume comparison across all 4 exchanges for tickers traded on at least 2 exchanges (Query 2b)
- **Medallion Data-Quality Quarantine**:
  - `quarantine_bad_records` — Dead-letter Parquet table storing all rejected/invalid raw rows tagged with explicit `rejection_reason` for auditability and replay

### Table Relationships

| Parent Table | Child Table | Cardinality | Join Key(s) | Description |
|---|---|---|---|---|
| `dim_exchange` | `fact_daily_stock_prices` | `1 : N` | `exchange_code` | Each exchange hosts many daily trading records; each price record belongs to exactly one exchange. |
| `dim_ticker` | `fact_daily_stock_prices` | `1 : N` | `ticker` | Each ticker has many daily price records across dates and exchanges. |
| `dim_date` | `fact_daily_stock_prices` | `1 : N` | `trade_date` | Each trading date has many ticker price records across exchanges. |
| `dim_ticker` | `agg_multi_exchange_volume` | `1 : 0..1` | `ticker` | A ticker appears in the multi-exchange volume mart only if it trades on 2 or more distinct exchanges. |

---

## 2. Attribute Descriptions

### Table 1: `dim_exchange` (Exchange Dimension)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `exchange_id` | `INT` | `PK`, `NOT NULL` | Surrogate integer key uniquely identifying each exchange (`1`–`4`). |
| `exchange_code` | `STRING` | `UK`, `NOT NULL` | Standardized short exchange code (`NASDAQ`, `NYSE`, `NYSE A`, `OTC`). |
| `exchange_name` | `STRING` | `NOT NULL` | Full human-readable exchange name (e.g., *NASDAQ Stock Market*, *New York Stock Exchange*, *NYSE American*, *Over-the-Counter*). |
| `country` | `STRING` | `NOT NULL` | Country of operation (`USA`). |
| `source_file` | `STRING` | `NOT NULL` | Raw CSV file name from which the exchange's records originate. |

### Table 2: `dim_ticker` (Security / Ticker Dimension)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `ticker_id` | `BIGINT` | `PK`, `NOT NULL` | Surrogate key generated deterministically per unique ticker symbol. |
| `ticker` | `STRING` | `UK`, `NOT NULL` | Uppercase trimmed stock ticker symbol (e.g., `A`, `AAPL`, `AACG`). |
| `exchange_count` | `INT` | `NOT NULL` | Number of distinct exchanges (`1`–`4`) where this ticker has clean trading records. |
| `first_trade_date` | `DATE` | `NOT NULL` | Earliest valid trading date observed for the ticker across all exchanges. |
| `last_trade_date` | `DATE` | `NOT NULL` | Latest valid trading date observed for the ticker across all exchanges. |

### Table 3: `dim_date` (Calendar Date Dimension)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `date_key` | `INT` | `PK`, `NOT NULL` | Integer surrogate key in `YYYYMMDD` format for fast range pruning. |
| `trade_date` | `DATE` | `UK`, `NOT NULL` | Validated calendar trading date (`YYYY-MM-DD`, between `1962-01-01` and `2024-12-31`). |
| `year` | `SMALLINT` | `NOT NULL` | Calendar year extracted from `trade_date`. |
| `quarter` | `TINYINT` | `NOT NULL` | Calendar quarter (`1`–`4`). |
| `month` | `TINYINT` | `NOT NULL` | Calendar month (`1`–`12`). |
| `day_of_week` | `TINYINT` | `NOT NULL` | Day of week (`1` = Sunday through `7` = Saturday in Spark `dayofweek`). |

### Table 4: `fact_daily_stock_prices` (Daily OHLCV & Industry Metrics Fact Table)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `trade_date` | `DATE` | `PK, FK`, `NOT NULL` | Trading session date; references `dim_date.trade_date`. |
| `ticker` | `STRING` | `PK, FK`, `NOT NULL` | Stock ticker symbol; references `dim_ticker.ticker`. |
| `exchange_code` | `STRING` | `PK, FK`, `NOT NULL` | Trading exchange; references `dim_exchange.exchange_code`. |
| `open_price` | `DOUBLE` | `NOT NULL`, `> 0` | First traded price when the market opened on `trade_date`. |
| `high_price` | `DOUBLE` | `NOT NULL`, `>= low, open, close` | Highest intraday price reached during the trading session. |
| `low_price` | `DOUBLE` | `NOT NULL`, `> 0`, `<= high, open, close` | Lowest intraday price reached during the trading session. |
| `close_price` | `DOUBLE` | `NOT NULL`, `> 0` | Final official closing price of the trading session. |
| `adj_close_price` | `DOUBLE` | `NOT NULL`, `> 0` | Closing price adjusted for corporate actions (stock splits and dividends). |
| `volume` | `BIGINT` | `NOT NULL`, `>= 0` | Total number of shares traded during the session. |
| `daily_profit` | `DOUBLE` | Derived | Intraday price gain/loss per share (`close_price - open_price`), used for Query 2a. |
| `daily_return_pct` | `DOUBLE` | Derived | Intraday percentage return (`((close_price - open_price) / open_price) * 100`). |
| `intraday_range` | `DOUBLE` | Derived | High-low price spread (`high_price - low_price`) measuring intraday price movement. |
| `intraday_volatility_pct` | `DOUBLE` | Derived | Normalized intraday volatility (`((high_price - low_price) / open_price) * 100`). |
| `dollar_volume` | `DOUBLE` | Derived | Approximate traded dollar value (`close_price * volume`) measuring market liquidity. |
| `sma_20` | `DOUBLE` | Derived | 20-trading-day Simple Moving Average of `close_price` partitioned by `(ticker, exchange_code)`. |
| `trend_signal` | `STRING` | Derived | Trend indicator (`ABOVE_SMA20` vs `BELOW_SMA20`) comparing `close_price` to `sma_20`. |
| `running_peak_close` | `DOUBLE` | Derived | Cumulative all-time-high `close_price` per `(ticker, exchange_code)` up to `trade_date`. |
| `drawdown_pct` | `DOUBLE` | Derived | Percentage drawdown from `running_peak_close` (`((close_price - running_peak_close) / running_peak_close) * 100`). |
| `is_corp_action_flag` | `BOOLEAN` | Derived | Flags `> 5%` day-over-day jump in `adj_close_price / close_price` ratio (stock split or dividend event). |
| `is_extreme_move_flag` | `BOOLEAN` | Derived | Flags extreme single-day intraday moves (`|daily_return_pct| > 50%`). |
| `is_zero_volume_flag` | `BOOLEAN` | Derived | Flags zero-volume illiquid trading sessions (`volume == 0`). |
| `year` | `INT` | Partition Key | Calendar year used alongside `exchange_code` for Parquet partition pruning. |

### Table 5: `agg_multi_exchange_volume` (Multi-Exchange Volume Mart — Query 2b)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `ticker` | `STRING` | `PK, FK`, `NOT NULL` | Ticker symbol appearing on at least 2 distinct exchanges. |
| `NASDAQ_Volumne` | `BIGINT` | `NOT NULL` | Total clean traded volume on `NASDAQ` (`0` if not traded on NASDAQ). *(Column name preserves exact prompt specification.)* |
| `NYSE_Volume` | `BIGINT` | `NOT NULL` | Total clean traded volume on `NYSE` (`0` if not traded on NYSE). |
| `NYSE_A_Volume` | `BIGINT` | `NOT NULL` | Total clean traded volume on `NYSE A` (`0` if not traded on NYSE A). |
| `OTC_Volume` | `BIGINT` | `NOT NULL` | Total clean traded volume on `OTC` (`0` if not traded on OTC). |
| `highest_vol_exchange` | `STRING` | `NOT NULL` | Name of the exchange (`NASDAQ`, `NYSE`, `NYSE A`, or `OTC`) with the maximum cumulative volume for `ticker`. |

### Table 6: `quarantine_bad_records` (Medallion Dead-Letter Quarantine Table)
| Attribute | Data Type | Key / Constraint | Description |
|---|---|---|---|
| `raw_date` | `STRING` | Nullable | Raw unparsed `Date` string from source CSV. |
| `raw_ticker` | `STRING` | Nullable | Raw `Ticker` string from source CSV. |
| `raw_exchange` | `STRING` | Nullable | Raw `Exchange` string from source CSV. |
| `open_price` | `DOUBLE` | Nullable | Parsed `Open` price (`NULL` if structurally non-numeric). |
| `high_price` | `DOUBLE` | Nullable | Parsed `High` price (`NULL` if structurally non-numeric). |
| `low_price` | `DOUBLE` | Nullable | Parsed `Low` price (`NULL` if structurally non-numeric). |
| `close_price` | `DOUBLE` | Nullable | Parsed `Close` price (`NULL` if structurally non-numeric). |
| `adj_close_price` | `DOUBLE` | Nullable | Parsed `Adj Close` price (`NULL` if structurally non-numeric). |
| `volume` | `BIGINT` | Nullable | Parsed `Volume` (`NULL` if structurally non-numeric). |
| `rejection_reason` | `STRING` | `NOT NULL` | Rejection category (`STRUCTURAL_INVALID`, `BAD_DATE_RANGE`, `NON_POSITIVE_PRICE`, `NEGATIVE_VOLUME`, or `OHLC_INCONSISTENCY`). |
