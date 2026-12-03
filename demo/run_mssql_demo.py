"""Live Dockerized SQL Server 2022 vs. DuckDB + Parquet offload & parity benchmark."""

from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import time
from urllib.parse import quote

import duckdb

from parity_cli.offload import _mssql_uri_to_conn_str

DEMO_DIR = Path("/tmp/parity_mssql_demo")
PARQUET_DIR = DEMO_DIR / "orders_parquet"
REF_PARQUET = DEMO_DIR / "reference.parquet"
SQL_FILE = DEMO_DIR / "analytics.sql"

TSQL_QUERY = """
SELECT TOP 10
    o.region,
    o.[customer tier] AS tier,
    COUNT_BIG(*) AS order_cnt,
    ROUND(SUM(ISNULL(o.amount, 0.0)), 4) AS total_amount,
    MAX(CAST(DATEADD(day, 7, o.order_date) AS DATE)) AS max_due_date
FROM dbo.orders AS o
GROUP BY o.region, o.[customer tier]
ORDER BY total_amount DESC, o.region ASC, o.[customer tier] ASC
""".strip()


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _load_mssql_extension(con: duckdb.DuckDBPyConnection) -> None:
    try:
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
    except duckdb.Error:
        con.execute("INSTALL mssql; LOAD mssql;")


def _wait_for_sql_server(master_conn_str: str, timeout_s: int = 60) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        con = duckdb.connect(database=":memory:")
        try:
            _load_mssql_extension(con)
            con.execute(f"ATTACH {_ql(master_conn_str)} AS ms_master (TYPE mssql, READ_ONLY);")
            con.execute("SELECT * FROM mssql_scan('ms_master', 'SELECT 1 AS ok')").fetchone()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(2)
        finally:
            con.close()
    raise TimeoutError(f"SQL Server did not become ready within {timeout_s}s: {last_err}")


def _run_cli(*args: str) -> None:
    cmd = [sys.executable, "-c", "from parity_cli.cli import app; app()", *args]
    result = subprocess.run(cmd, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"CLI command failed (exit={result.returncode}): parity {' '.join(args)}")


def _insert_orders_sql(start_id: int, end_id: int) -> str:
    return f"""
        INSERT INTO ms.dbo.orders (id, region, "customer tier", amount, order_date, updated_seq)
        SELECT
            i AS id,
            CASE (i % 5)
                WHEN 0 THEN 'us-east'
                WHEN 1 THEN 'us-west'
                WHEN 2 THEN 'eu-central'
                WHEN 3 THEN 'ap-south'
                ELSE 'latam'
            END AS region,
            CASE (i % 3)
                WHEN 0 THEN 'enterprise'
                WHEN 1 THEN 'growth'
                ELSE 'starter'
            END AS "customer tier",
            CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(ROUND((i % 500) * 1.15, 2) AS DOUBLE) END AS amount,
            DATE '2026-01-01' + CAST(i % 90 AS INTEGER) AS order_date,
            i AS updated_seq
        FROM range({start_id}, {end_id + 1}) t(i)
    """


def main() -> None:
    parser = argparse.ArgumentParser(description="Live SQL Server 2022 vs. DuckDB + Parquet benchmark.")
    parser.add_argument("--rows", type=int, default=500_000, help="Total synthetic rows (default: 500000).")
    parser.add_argument("--password", type=str, default="ParityDemo!2026", help="SQL Server SA password.")
    args = parser.parse_args()

    if args.rows < 2:
        raise ValueError("--rows must be at least 2.")

    inc_rows = min(10_000, args.rows // 2)
    initial_rows = args.rows - inc_rows

    if DEMO_DIR.exists():
        shutil.rmtree(DEMO_DIR)
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    SQL_FILE.write_text(TSQL_QUERY + "\n", encoding="utf-8")

    encoded_pw = quote(args.password, safe="")
    master_uri = f"mssql://sa:{encoded_pw}@localhost:1433/master?trust_server_certificate=yes"
    demo_uri = f"mssql://sa:{encoded_pw}@localhost:1433/parity_demo?trust_server_certificate=yes"
    master_conn = _mssql_uri_to_conn_str(master_uri)
    demo_conn = _mssql_uri_to_conn_str(demo_uri)

    # Step 1: Wait for SQL Server readiness
    print("[mssql-demo] Step 1/6: Waiting for SQL Server on localhost:1433...")
    _wait_for_sql_server(master_conn, timeout_s=60)

    # Step 2: Create database, table, and bulk-load initial rows
    print(f"[mssql-demo] Step 2/6: Creating parity_demo.dbo.orders and loading {initial_rows:,} rows...")
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(master_conn)} AS ms_master (TYPE mssql);")
        con.execute(
            "SELECT mssql_exec('ms_master', "
            "'IF DB_ID(''parity_demo'') IS NULL CREATE DATABASE parity_demo;')"
        )
        con.execute(f"ATTACH {_ql(demo_conn)} AS ms (TYPE mssql);")
        con.execute(
            "SELECT mssql_exec('ms', "
            "'IF OBJECT_ID(''dbo.orders'', ''U'') IS NOT NULL DROP TABLE dbo.orders; "
            "CREATE TABLE dbo.orders ("
            "id BIGINT NOT NULL, "
            "region VARCHAR(32) NOT NULL, "
            "[customer tier] VARCHAR(32) NOT NULL, "
            "amount FLOAT NULL, "
            "order_date DATE NOT NULL, "
            "updated_seq BIGINT NOT NULL);')"
        )
        con.execute("SELECT mssql_refresh_cache('ms')")
        con.execute(_insert_orders_sql(1, initial_rows))
    finally:
        con.close()

    # Step 3: Initial full offload via parity CLI
    print(f"\n[mssql-demo] Step 3/6: Initial full offload ({initial_rows:,} rows) to Parquet...")
    _run_cli(
        "offload",
        "--source-uri", demo_uri,
        "--table", "dbo.orders",
        "--out", str(PARQUET_DIR),
        "--watermark-col", "updated_seq",
    )

    # Step 4: Insert remaining rows & run incremental watermark offload
    print(f"\n[mssql-demo] Step 4/6: Inserting {inc_rows:,} new rows & running incremental offload...")
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(demo_conn)} AS ms (TYPE mssql);")
        con.execute(_insert_orders_sql(initial_rows + 1, args.rows))
    finally:
        con.close()

    _run_cli(
        "offload",
        "--source-uri", demo_uri,
        "--table", "dbo.orders",
        "--out", str(PARQUET_DIR),
        "--watermark-col", "updated_seq",
    )

    # Step 5: Execute analytical T-SQL query directly on SQL Server & write reference Parquet
    print("\n[mssql-demo] Step 5/6: Timing live T-SQL query on SQL Server via mssql_scan...")
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(demo_conn)} AS ms (TYPE mssql, READ_ONLY);")
        t0 = time.perf_counter()
        con.execute(
            f"COPY (SELECT * FROM mssql_scan('ms', {_ql(TSQL_QUERY)})) "
            f"TO {_ql(str(REF_PARQUET))} (FORMAT PARQUET)"
        )
        source_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    finally:
        con.close()
    print(f"[mssql-demo] SQL Server live query latency: {source_ms:.3f} ms")

    # Step 6: Translate T-SQL & run parity bench
    print("\n[mssql-demo] Step 6/6: Translating T-SQL and running parity bench against Parquet...")
    _run_cli("translate", str(SQL_FILE), "--map", f"dbo.orders={PARQUET_DIR}")
    _run_cli(
        "bench",
        "--tsql", str(SQL_FILE),
        "--map", f"dbo.orders={PARQUET_DIR}",
        "--reference", str(REF_PARQUET),
        "--keys", "region,tier",
        "--source-ms", str(source_ms),
    )


if __name__ == "__main__":
    main()
