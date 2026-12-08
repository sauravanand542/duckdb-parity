"""Tests for T-SQL translator, incremental Parquet offloader, and bridge benchmark CLI."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
from typer.testing import CliRunner

from parity_cli.benchmark import run_bridge_benchmark
from parity_cli.cli import app
from parity_cli.offload import _mssql_uri_to_conn_str, attach_and_offload, offload_to_parquet
from parity_cli.tsql import translate_tsql_to_duckdb


def test_tsql_translation_and_table_rewrite() -> None:
    tsql = """
        SELECT TOP 5
            o.[order id],
            ISNULL(o.amount, 0) AS safe_amount,
            DATEADD(day, 7, o.order_date) AS due_date,
            GETDATE() AS run_ts
        FROM dbo.Orders AS o
        JOIN customers c ON o.customer_id = c.id
    """
    table_map = {
        "dbo.orders": "/data/orders.parquet",
        "dbo.customers": "/data/customers.parquet",
    }
    res = translate_tsql_to_duckdb(tsql, table_map=table_map)

    assert res.error is None
    assert "LIMIT 5" in res.duckdb_sql
    assert '"order id"' in res.duckdb_sql
    assert "coalesce(o.amount, 0)" in res.duckdb_sql.lower()
    assert "INTERVAL" in res.duckdb_sql.upper()
    assert "CURRENT_TIMESTAMP" in res.duckdb_sql.upper()
    assert "read_parquet('/data/orders.parquet') AS o" in res.duckdb_sql
    assert "read_parquet('/data/customers.parquet') AS c" in res.duckdb_sql
    assert res.rewritten_tables == {
        "dbo.Orders": "/data/orders.parquet",
        "customers": "/data/customers.parquet",
    }


def test_tsql_float_cast_maps_to_duckdb_double() -> None:
    res = translate_tsql_to_duckdb(
        "SELECT SUM(CAST(f.SalesAmount AS FLOAT)) AS total_sales FROM dbo.FactInternetSales f",
        table_map={"dbo.FactInternetSales": "/data/fact.parquet"},
    )
    assert res.error is None
    assert "CAST(f.SalesAmount AS DOUBLE)" in res.duckdb_sql


def test_tsql_invalid_returns_structured_error() -> None:
    res = translate_tsql_to_duckdb("SELECT FROM WHERE (")
    assert res.error is not None
    assert res.duckdb_sql == ""

    empty_res = translate_tsql_to_duckdb("   ")
    assert empty_res.error is not None


def test_full_and_incremental_watermark_offload(tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_parquet"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("CREATE TABLE orders (id INT, amount DOUBLE, updated_seq INT)")
        con.execute("INSERT INTO orders VALUES (1, 10.0, 100), (2, 20.0, 101), (3, 30.0, 102)")

        # 1. Initial full offload
        r1 = offload_to_parquet(con, "orders", out_dir, watermark_column="updated_seq")
        assert r1.error is None
        assert r1.mode == "full"
        assert r1.rows_exported == 3
        assert len(r1.files_written) == 1
        assert r1.previous_watermark is None
        assert r1.new_watermark == 102

        # 2. Insert 2 new rows + 1 unchanged/older watermark row
        con.execute("INSERT INTO orders VALUES (4, 40.0, 103), (5, 50.0, 104), (6, 60.0, 101)")
        r2 = offload_to_parquet(con, "orders", out_dir, watermark_column="updated_seq")
        assert r2.error is None
        assert r2.mode == "incremental"
        assert r2.rows_exported == 2
        assert len(r2.files_written) == 1
        assert r2.previous_watermark == 102
        assert r2.new_watermark == 104

        # 3. Third run with no new rows exports 0 rows and writes no files
        r3 = offload_to_parquet(con, "orders", out_dir, watermark_column="updated_seq")
        assert r3.error is None
        assert r3.mode == "incremental"
        assert r3.rows_exported == 0
        assert r3.files_written == []
        assert r3.previous_watermark == 104
        assert r3.new_watermark == 104

        # Verify total exported rows across parquet files == 5 (initial 3 + 2 incremental)
        glob_path = str(out_dir / "**" / "*.parquet").replace("'", "''")
        total = con.execute(f"SELECT COUNT(*) FROM read_parquet('{glob_path}')").fetchone()[0]
        assert total == 5
    finally:
        con.close()


def test_attach_and_offload_duckdb_uri_and_cli(tmp_path: Path) -> None:
    db_path = tmp_path / "source.duckdb"
    c = duckdb.connect(str(db_path))
    try:
        c.execute("CREATE TABLE items (id INT, wm INT)")
        c.execute("INSERT INTO items VALUES (1, 10), (2, 20)")
    finally:
        c.close()

    out_dir = tmp_path / "cli_offload"
    runner = CliRunner()
    res = runner.invoke(
        app,
        [
            "offload",
            "--source-uri",
            f"duckdb://{db_path}",
            "--table",
            "items",
            "--out",
            str(out_dir),
            "--watermark-col",
            "wm",
        ],
    )
    assert res.exit_code == 0, res.output
    assert (out_dir / "part_0000.parquet").exists()

    # Unsupported scheme returns structured error
    err_report = attach_and_offload("unknown://host/db", "items", tmp_path / "bad_out")
    assert err_report.error is not None


def test_bridge_benchmark_and_cli(tmp_path: Path) -> None:
    orders_pq = tmp_path / "orders.parquet"
    ref_ok_pq = tmp_path / "ref_ok.parquet"
    ref_drift_pq = tmp_path / "ref_drift.parquet"
    sql_file = tmp_path / "agg.sql"

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (1, 'us', 10.0::DOUBLE),
                    (2, 'us', NULL::DOUBLE),
                    (3, 'eu', 25.5::DOUBLE)
                ) AS t(id, region, amount)
            ) TO '{str(orders_pq).replace("'", "''")}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('eu', 1::BIGINT, 25.5::DOUBLE),
                    ('us', 2::BIGINT, 10.0::DOUBLE)
                ) AS t(region, order_cnt, total_amt)
            ) TO '{str(ref_ok_pq).replace("'", "''")}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('eu', 1::BIGINT, 25.5::DOUBLE),
                    ('us', 2::BIGINT, 99.0::DOUBLE)
                ) AS t(region, order_cnt, total_amt)
            ) TO '{str(ref_drift_pq).replace("'", "''")}' (FORMAT PARQUET)
            """
        )
    finally:
        con.close()

    tsql = """
        SELECT
            o.[region],
            COUNT(*) AS order_cnt,
            SUM(ISNULL(o.amount, 0)) AS total_amt
        FROM dbo.orders o
        GROUP BY o.[region]
    """
    sql_file.write_text(tsql, encoding="utf-8")

    bench_ok = run_bridge_benchmark(
        tsql=tsql,
        table_map={"dbo.orders": str(orders_pq)},
        reference_parquet=str(ref_ok_pq),
        key_columns=["region"],
        source_elapsed_ms=25.0,
    )
    assert bench_ok.error is None
    assert bench_ok.parity.is_parity is True
    assert bench_ok.duckdb_elapsed_ms > 0
    assert bench_ok.speedup > 0

    runner = CliRunner()
    # Translate CLI from .sql file
    t_res = runner.invoke(app, ["translate", str(sql_file), "--map", f"dbo.orders={orders_pq}"])
    assert t_res.exit_code == 0, t_res.output
    assert "read_parquet(" in t_res.output

    # Bench CLI pass
    json_out = tmp_path / "bench.json"
    b_ok = runner.invoke(
        app,
        [
            "bench",
            "--tsql",
            str(sql_file),
            "--map",
            f"dbo.orders={orders_pq}",
            "--reference",
            str(ref_ok_pq),
            "--keys",
            "region",
            "--json-out",
            str(json_out),
        ],
    )
    assert b_ok.exit_code == 0, b_ok.output
    assert json.loads(json_out.read_text(encoding="utf-8"))["parity"]["is_parity"] is True

    # Bench CLI drift -> exit 1
    b_fail = runner.invoke(
        app,
        [
            "bench",
            "--tsql",
            tsql,
            "--map",
            f"dbo.orders={orders_pq}",
            "--reference",
            str(ref_drift_pq),
            "--keys",
            "region",
        ],
    )
    assert b_fail.exit_code == 1


def test_offload_directory_expands_glob_in_translate_and_benchmark(tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_dir"
    ref_pq = tmp_path / "ref_orders.parquet"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("CREATE TABLE orders (id INT, region VARCHAR, amount DOUBLE, wm INT)")
        con.execute("INSERT INTO orders VALUES (1, 'us', 10.0, 1), (2, 'eu', 20.0, 2)")
        r1 = offload_to_parquet(con, "orders", out_dir, watermark_column="wm")
        assert r1.rows_exported == 2

        con.execute("INSERT INTO orders VALUES (3, 'us', 30.0, 3)")
        r2 = offload_to_parquet(con, "orders", out_dir, watermark_column="wm")
        assert r2.rows_exported == 1

        con.execute(
            f"COPY (SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY region) "
            f"TO '{str(ref_pq).replace(chr(39), chr(39)*2)}' (FORMAT PARQUET)"
        )
    finally:
        con.close()

    tsql = "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM dbo.orders GROUP BY region"
    tr = translate_tsql_to_duckdb(tsql, table_map={"dbo.orders": str(out_dir)})
    expected_glob = str(out_dir / "**" / "*.parquet")
    assert tr.error is None
    assert f"read_parquet('{expected_glob}')" in tr.duckdb_sql
    assert tr.rewritten_tables["dbo.orders"] == expected_glob

    bench = run_bridge_benchmark(
        tsql=tsql,
        table_map={"dbo.orders": str(out_dir)},
        reference_parquet=str(ref_pq),
        key_columns=["region"],
    )
    assert bench.error is None
    assert bench.parity.is_parity is True


def test_full_offload_removes_stale_incremental_parts(tmp_path: Path) -> None:
    out_dir = tmp_path / "orders_cleanup"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("CREATE TABLE orders (id INT, wm INT)")
        con.execute("INSERT INTO orders VALUES (1, 10), (2, 20)")
        offload_to_parquet(con, "orders", out_dir, watermark_column="wm")

        con.execute("INSERT INTO orders VALUES (3, 30)")
        offload_to_parquet(con, "orders", out_dir, watermark_column="wm")
        assert (out_dir / "part_0000.parquet").exists()
        assert (out_dir / "part_0001.parquet").exists()

        # Re-run full offload (watermark_column=None) after replacing table contents
        con.execute("DELETE FROM orders WHERE id = 2")
        full_report = offload_to_parquet(con, "orders", out_dir, watermark_column=None)
        assert full_report.error is None
        assert full_report.mode == "full"
        assert full_report.rows_exported == 2
        assert (out_dir / "part_0000.parquet").exists()
        assert not (out_dir / "part_0001.parquet").exists()

        glob_path = str(out_dir / "**" / "*.parquet").replace("'", "''")
        total = con.execute(f"SELECT COUNT(*) FROM read_parquet('{glob_path}')").fetchone()[0]
        assert total == 2
    finally:
        con.close()


def test_mssql_uri_to_conn_str() -> None:
    # URL-encoded password with '!' and '@', default port (1433) and default database (master)
    conn_default = _mssql_uri_to_conn_str("mssql://sa:Parity%21%402026@db.internal")
    assert conn_default == (
        "Server=db.internal,1433;Database=master;"
        "User Id=sa;Password=Parity!@2026;TrustServerCertificate=yes"
    )

    # Custom port, database, sqlserver:// scheme, and explicit trust_server_certificate=no
    conn_custom = _mssql_uri_to_conn_str(
        "sqlserver://app_user:p%40ss%21@sql.example.com:11433/parity_demo?trust_server_certificate=no"
    )
    assert conn_custom == (
        "Server=sql.example.com,11433;Database=parity_demo;"
        "User Id=app_user;Password=p@ss!;TrustServerCertificate=no"
    )

    # Passthrough ADO.NET Server=... connection string unchanged
    raw_ado = "Server=localhost,1433;Database=parity_demo;User Id=sa;Password=ParityDemo!2026;TrustServerCertificate=yes"
    assert _mssql_uri_to_conn_str(raw_ado) == raw_ado


def test_composite_watermark_tie_incremental_offload_cli(tmp_path: Path) -> None:
    db_path = tmp_path / "tie_source.duckdb"
    out_dir = tmp_path / "tie_out"
    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE TABLE events (watermark INT, id INT, payload VARCHAR)")
        con.execute("INSERT INTO events VALUES (101, 1, 'a'), (102, 1, 'b')")
    finally:
        con.close()

    runner = CliRunner()
    r1 = runner.invoke(
        app,
        [
            "offload",
            "--source-uri", f"duckdb://{db_path}",
            "--table", "events",
            "--out", str(out_dir),
            "--watermark-col", "watermark",
            "--watermark-key", "id",
        ],
    )
    assert r1.exit_code == 0, r1.output
    assert "Watermark Key" in r1.output
    assert "(102, 1)" in r1.output

    # Insert a same-watermark tie (102, 2) and a newer watermark row (103, 1)
    con = duckdb.connect(str(db_path))
    try:
        con.execute("INSERT INTO events VALUES (102, 2, 'tie'), (103, 1, 'newer')")
    finally:
        con.close()

    r2 = runner.invoke(
        app,
        [
            "offload",
            "--source-uri", f"duckdb://{db_path}",
            "--table", "events",
            "--out", str(out_dir),
            "--watermark-col", "watermark",
            "--watermark-key", "id",
        ],
    )
    assert r2.exit_code == 0, r2.output
    assert "(102, 1)" in r2.output
    assert "(103, 1)" in r2.output
    assert (out_dir / "part_0001.parquet").exists()

    # Check exported rows in part_0001 and total rows across all parts (zero duplicates)
    check_con = duckdb.connect(database=":memory:")
    try:
        part1_rows = check_con.execute(
            f"SELECT watermark, id, payload FROM read_parquet('{out_dir / 'part_0001.parquet'}') ORDER BY watermark, id"
        ).fetchall()
        assert part1_rows == [(102, 2, "tie"), (103, 1, "newer")]

        glob_path = str(out_dir / "**" / "*.parquet").replace("'", "''")
        all_rows = check_con.execute(
            f"SELECT watermark, id, payload FROM read_parquet('{glob_path}') ORDER BY watermark, id"
        ).fetchall()
        assert all_rows == [(101, 1, "a"), (102, 1, "b"), (102, 2, "tie"), (103, 1, "newer")]
    finally:
        check_con.close()

    # Third incremental run with no new rows exports 0 rows and creates no new file
    r3 = runner.invoke(
        app,
        [
            "offload",
            "--source-uri", f"duckdb://{db_path}",
            "--table", "events",
            "--out", str(out_dir),
            "--watermark-col", "watermark",
            "--watermark-key", "id",
        ],
    )
    assert r3.exit_code == 0, r3.output
    assert not (out_dir / "part_0002.parquet").exists()


def test_composite_watermark_timestamp_and_string_literals(tmp_path: Path) -> None:
    out_dir = tmp_path / "ts_tie_out"
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("CREATE TABLE logs (updated_at TIMESTAMP, row_id VARCHAR)")
        con.execute(
            "INSERT INTO logs VALUES "
            "(TIMESTAMP '2026-01-01 10:00:00', 'a1'), "
            "(TIMESTAMP '2026-01-01 10:00:00', 'a2')"
        )
        r1 = offload_to_parquet(
            con, "logs", out_dir, watermark_column="updated_at", watermark_key="row_id"
        )
        assert r1.error is None
        assert r1.rows_exported == 2
        assert r1.new_watermark_key == "a2"

        con.execute(
            "INSERT INTO logs VALUES "
            "(TIMESTAMP '2026-01-01 10:00:00', 'b1'), "
            "(TIMESTAMP '2026-01-01 10:00:01', 'a0')"
        )
        r2 = offload_to_parquet(
            con, "logs", out_dir, watermark_column="updated_at", watermark_key="row_id"
        )
        assert r2.error is None
        assert r2.rows_exported == 2
        assert r2.new_watermark_key == "a0"
    finally:
        con.close()


def test_watermark_key_without_watermark_col_fails(tmp_path: Path) -> None:
    db_path = tmp_path / "err_source.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE TABLE events (id INT)")
        con.execute("INSERT INTO events VALUES (1)")
        api_report = offload_to_parquet(
            con, "events", tmp_path / "api_out", watermark_column=None, watermark_key="id"
        )
        assert api_report.error is not None
        assert "watermark_key" in api_report.error
    finally:
        con.close()

    runner = CliRunner()
    res = runner.invoke(
        app,
        [
            "offload",
            "--source-uri", f"duckdb://{db_path}",
            "--table", "events",
            "--out", str(tmp_path / "cli_out"),
            "--watermark-key", "id",
        ],
    )
    assert res.exit_code == 1
    assert "watermark_key" in res.output
