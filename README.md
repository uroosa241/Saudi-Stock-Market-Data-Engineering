# Saudi Stock Market Data Engineering

A data pipeline for Saudi stock market (Tadawul) data, built with Azure Data Lake Storage, Databricks, Delta Lake and dbt using a Bronze → Silver → Gold design.

## Architecture

```mermaid
flowchart LR
    A[Stock market API JSON<br/>in ADLS] -->|Auto Loader| B[Bronze<br/>raw Delta tables]
    B -->|dbt incremental merge| C[Silver<br/>typed and deduplicated]
    C -->|dbt tables| D[Gold<br/>daily analytics]
```

## Layers

| Layer | Models | Purpose |
|---|---|---|
| Bronze | `raw_companies`, `raw_stock_prices`, `raw_sector_performance`, `raw_market_summary` | Raw JSON, one row per file version, keeping history |
| Silver | `companies`, `quotes`, `sector_snapshots`, `market_snapshots` | Explicit schemas, cleaning, deduplication, Riyadh trade date |
| Gold | `market_summary_daily`, `sector_performance_daily`, `top_movers_daily` | Daily TASI summary, sector ranking, top gainers and losers |

## Data quality

- dbt tests for uniqueness, nulls and accepted values
- Check that all 21 TASI sectors are present
- Reconciliation of sector stock counts with market breadth

Completeness checks only warn while `fail_on_incomplete` is `false`.

### Known limitations (from profiling on 2026-11-05)

- Only page 1 of companies was extracted (100 of 523 securities)
- Stock prices contained only one symbol (2222)
- The sector feed returned 20 of 21 sectors
- The symbol-to-sector seed covers only part of the market

## PySpark Silver notebook

`notebooks/silver.py` profiles the raw data, ingests Bronze and also builds a PySpark Silver layer, alongside the dbt models:

- **Tables:** `fct_quote_snapshot`, `fct_market_snapshot`, `fct_sector_snapshot`, `ref_security_sector` and `dim_security` (SCD Type 2 history)
- **Contracts:** explicit schemas, `DECIMAL` money columns, UTC timestamps with Riyadh `trade_date`, and an end-of-day flag
- **Quality:** row-level rules, a quarantine table, `CHECK` constraints and a run log for completeness, reconciliation, integrity and freshness
- **Loading:** incremental, idempotent `MERGE` for fact tables, with a full-refresh option
- **Gold readiness:** Change Data Feed and views for current securities, latest quotes and trade-date status

`notebooks/Saudi Bronze Data Issues.py` summarises the source problems and corrections.

## CI/CD

GitHub Actions runs `dbt build` on each pull request to `main`, in separate per-PR schemas, and drops them when the pull request is closed.

## Project structure

```
.github/workflows/   CI and cleanup
models/silver/       Cleaned incremental models
models/gold/         Analytics models
notebooks/           Profiling, Bronze ingestion, data issues
seeds/               Symbol-to-sector mapping
tests/               Custom data tests
macros/              Schema naming
```

## How to run

**Requirements:** a Databricks workspace with a `dbt_saudi` catalog, access to the ADLS storage, and Python 3.11.

1. Load Bronze by running the "Bronze ingestion with history" cell in `notebooks/silver.py`.
2. Install dbt: `pip install dbt-core dbt-databricks`
3. Add a `saudi_stock_market` profile to `~/.dbt/profiles.yml` with your host, HTTP path and token.
4. Run:

```bash
dbt deps
dbt build
```
