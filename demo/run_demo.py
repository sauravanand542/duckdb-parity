"""Self-contained 100,000-row local demo of parity-cli offload, translate, and bench."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import sys
import time

import duckdb


DEMO_DIR = Path("/tmp/parity_demo")
DB_PATH = DEMO_DIR / "source.duckdb"
PARQUET_DIR = DEMO_DIR / "orders_parquet"
REF_PARQUET = DEMO_DIR / "reference.parquet"
SQL_FILE = DEMO_DIR / "analytics.sql"

TSQL_QUERY = """
SELECT TOP 10
    o.region,
    o.[customer tier] AS tier,
    COUNT(*) AS order_cnt,
    ROUND(SUM(ISNULL(o.amount, 0.0)), 4) AS total_amount,
    MAX(DATEADD(day, 7, o.order_date)) AS max_due_date
FROM dbo.orders AS o
GROUP BY o.region, o.[customer tier]
ORDER BY total_amount DESC, o.region ASC, o.[customer tier] ASC
""".strip()


def _run_cli(*args: str) -> None:
    cmd = [sys.executable, "-c", "from parity_cli.cli import app; app()", *args]
    result = subprocess.run(cmd, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"CLI command failed (exit={result.returncode}): parity {' '.join(args)}")


def main() -> None:
    if DEMO_DIR.exists():
        shutil.rmtree(DEMO_DIR)
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    SQL_FILE.write_text(TSQL_QUERY + "\n", encoding="utf-8")

    # 1. Seed 95,000 initial rows in a temporary DuckDB source database
    print(f"[demo] Creating synthetic source database in {DB_PATH} (95,000 initial rows)...")
    con = duckdb.connect(str(DB_PATH))
    try:
        con.execute(
            """
            CREATE TABLE orders AS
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
                CASE WHEN i % 10 = 0 THEN NULL ELSE ROUND((i % 500) * 1.15, 2) END AS amount,
                DATE '2026-01-01' + CAST(i % 90 AS INTEGER) AS order_date,
                i AS updated_seq
            FROM range(1, 95001) t(i)
            """
        )
    finally:
        con.close()

    # 2. Initial full offload
    print("\n[demo] Step 1/4: Initial full offload (95,000 rows)...")
    _run_cli(
        "offload",
        "--source-uri", f"duckdb://{DB_PATH}",
        "--table", "orders",
        "--out", str(PARQUET_DIR),
        "--watermark-col", "updated_seq",
    )

    # 3. Append 5,000 new rows (total 100,000) and run incremental watermark sync
    print("\n[demo] Step 2/4: Appending 5,000 new rows (100,000 total) & running incremental offload...")
    con = duckdb.connect(str(DB_PATH))
    try:
        con.execute(
            """
            INSERT INTO orders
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
                CASE WHEN i % 10 = 0 THEN NULL ELSE ROUND((i % 500) * 1.15, 2) END AS amount,
                DATE '2026-01-01' + CAST(i % 90 AS INTEGER) AS order_date,
                i AS updated_seq
            FROM range(95001, 100001) t(i)
            """
        )
        t0 = time.perf_counter()
        con.execute(
            f"""
            COPY (
                SELECT
                    region,
                    "customer tier" AS tier,
                    COUNT(*) AS order_cnt,
                    ROUND(SUM(COALESCE(amount, 0.0)), 4) AS total_amount,
                    MAX(order_date + INTERVAL 7 DAY) AS max_due_date
                FROM orders
                GROUP BY region, "customer tier"
                ORDER BY total_amount DESC, region ASC, "customer tier" ASC
                LIMIT 10
            ) TO '{str(REF_PARQUET).replace("'", "''")}' (FORMAT PARQUET)
            """
        )
        source_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    finally:
        con.close()

    _run_cli(
        "offload",
        "--source-uri", f"duckdb://{DB_PATH}",
        "--table", "orders",
        "--out", str(PARQUET_DIR),
        "--watermark-col", "updated_seq",
    )

    # 4. Translate T-SQL query against the offloaded Parquet directory
    print("\n[demo] Step 3/4: Translating T-SQL analytical query to DuckDB SQL...")
    _run_cli("translate", str(SQL_FILE), "--map", f"dbo.orders={PARQUET_DIR}")

    # 5. Benchmark DuckDB execution over Parquet + verify 100% parity
    print("\n[demo] Step 4/4: Running parity bench against 100,000-row reference output...")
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
