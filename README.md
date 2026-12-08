# parity-cli

**Deterministic DuckDB Parquet parity verifier & T-SQL-to-DuckDB offload bridge.**

Compare Parquet datasets with pure DuckDB SQL, incrementally offload relational tables (DuckDB, SQLite, SQL Server) into Parquet, translate T-SQL analytical queries to DuckDB SQL via `sqlglot`, and verify end-to-end query parity and latency.

## Demo

https://github.com/user-attachments/assets/70d1ae8f-e6a1-4c94-9d4b-31fb81f2374c

### Live SQL Server 2022 vs. DuckDB + Parquet Benchmarks

All benchmarks run against Dockerized SQL Server 2022 using DuckDB's `mssql` community extension (zero ODBC drivers) with 100% schema, row-count, and value parity verified by `parity bench`:

| Dataset | Workload / Edge Cases Tested | SQL Server | DuckDB + Parquet | Speedup | Parity |
| :--- | :--- | ---: | ---: | ---: | :---: |
| **AdventureWorksDW2022** | 60k fact rows, 3-table star-schema join, `MONEY`/`NVARCHAR` | 99.8 ms | 25.9 ms | **3.85x** | PASS |
| **WideWorldImportersDW** | 228k fact rows, non-`dbo` schemas, spaces in table/col names, columnstore index | 265.2 ms | 33.1 ms | **8.02x** | PASS |
| **NYC Yellow Taxi (2024-01)** | 1,000,000 real trips, full + 50k incremental watermark sync, NULL fares/passengers | 195.2 ms | 23.6 ms | **8.27x** | PASS |

## Quickstart

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Run the test suite:

```bash
pytest -q
```

## Commands

### 1. `parity diff` — Compare two Parquet datasets

```bash
parity diff source.parquet target.parquet \
  --keys order_id,line_id \
  --tol 1e-6 \
  --json-out report.json
```

Exits `0` on full schema, row-count, and value parity; exits `1` on any mismatch or error.

### 2. `parity offload` — Full & incremental Parquet export

```bash
parity offload \
  --source-uri duckdb:///path/to/orders.duckdb \
  --table orders \
  --out ./parquet_out/orders \
  --watermark-col updated_seq \
  --watermark-key order_id
```

Supports `duckdb://`, `sqlite://`, and `mssql://` source URIs. The first run writes `part_0000.parquet`; subsequent runs with `--watermark-col` export only rows strictly newer than `MAX(watermark_col)` into new `part_XXXX.parquet` files (skipping writes when zero new rows exist). Add optional `--watermark-key` to use a composite `(watermark, key)` checkpoint so rows arriving later with the same watermark value are never skipped. Re-running without `--watermark-col` performs a clean full refresh and removes stale incremental parts.

### 3. `parity translate` — Rewrite T-SQL into DuckDB SQL

```bash
parity translate "SELECT TOP 5 [order id], ISNULL(amount, 0), DATEADD(day, 7, order_date) FROM dbo.orders o" \
  --map dbo.orders=./parquet_out/orders
```

Accepts either a raw T-SQL string or a `.sql` file path. Directory mappings automatically expand to `<dir>/**/*.parquet`, and table aliases and CTEs are preserved.

### 4. `parity bench` — End-to-end latency & parity check

```bash
parity bench \
  --tsql query.sql \
  --map dbo.orders=./parquet_out/orders \
  --reference reference_output.parquet \
  --keys region \
  --tol 1e-6 \
  --json-out bench_report.json
```

Translates the T-SQL query, executes it against the mapped Parquet files in DuckDB, records `duckdb_elapsed_ms` (and speedup if `--source-ms` is provided), and runs `parity diff` against `--reference`. Exits `0` on full parity, `1` on mismatch or error.

## Edge Cases Handled

- **`NaN` and `Inf` floats**: Treats `NaN == NaN`, `+Inf == +Inf`, and `-Inf == -Inf` as matches while flagging `NaN` vs. finite/`Inf` and `+Inf` vs. `-Inf` as mismatches (`ISFINITE`-guarded tolerance checks).
- **`NULL` vs. non-`NULL`**: `IS DISTINCT FROM` and explicit NULL-mismatch counters treat `NULL == NULL` as a match and `NULL != value` as a mismatch.
- **Floating-point & `DECIMAL` tolerance**: Explicit `ABS(a - b) > tol` checks with non-finite tolerance validation (`NaN`, `Inf`, negative values rejected).
- **Duplicate primary keys**: Detects duplicate keys on source/target before joining and skips value comparison (`DuplicateKeyError`) to prevent Cartesian blowups.
- **Single-pass value aggregation**: Aggregates per-column mismatch counts and total mismatched rows in one `INNER JOIN` scan, falling back per column only if mixed column types raise a DuckDB error, and fetches `LIMIT 5` samples only for mismatched columns.
- **Incremental watermark sync**: Queries `MAX(watermark_column)` across existing Parquet parts (`**/*.parquet`) and skips empty deltas. With `--watermark-key`, tracks a composite `(watermark, key)` checkpoint using an expanded `(w > last_w) OR (w = last_w AND k > last_k)` predicate (T-SQL compatible) so same-watermark ties are never missed.

## Running the Demos

### Local Quickstart Demo (No Docker)

Run a self-contained 100,000-row local offload, T-SQL translation, and parity/latency benchmark in `/tmp/parity_demo`:

```bash
python demo/run_demo.py
```

### Live SQL Server 2022 Benchmarks (Docker)

Start the SQL Server 2022 container once:

```bash
docker compose -f demo/docker-compose.yml up -d
```

Then run any of the live SQL Server benchmarks:

- **Synthetic 500k-row offload + incremental sync:**
  ```bash
  python demo/run_mssql_demo.py
  ```
- **AdventureWorksDW2022 (Microsoft official `.bak`):** Restores `AdventureWorksDW2022`, offloads `FactInternetSales`, `DimProduct`, and `DimSalesTerritory`, and verifies 3-table star-schema parity:
  ```bash
  python demo/run_adventureworks_demo.py
  ```
- **WideWorldImportersDW (Microsoft official `.bak`):** Restores `WideWorldImportersDW` (testing non-`dbo` schemas `Fact.*` / `Dimension.*`, spaces in table/column names, and columnstore tables) and verifies star-schema parity:
  ```bash
  python demo/run_wwi_demo.py
  ```
- **NYC Yellow Taxi (1M+ real operational trips):** Downloads public January 2024 NYC TLC trips and taxi zones, runs full + 5% incremental watermark offload (`trip_id`), and benchmarks a multi-table join (`--rows 0` loads all ~2.96M rows):
  ```bash
  python demo/run_nyc_taxi_demo.py --rows 1000000
  ```

Tear down the container when finished:

```bash
docker compose -f demo/docker-compose.yml down -v
```
