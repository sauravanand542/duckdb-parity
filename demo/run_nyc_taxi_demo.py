"""Real NYC TLC Yellow Taxi benchmark on Docker SQL Server 2022 vs. DuckDB + Parquet."""

from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import time
from urllib.parse import quote
import urllib.request

import duckdb

from parity_cli.offload import _mssql_uri_to_conn_str

TRIPS_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

DEMO_DIR = Path("/tmp/parity_taxi_demo")
PARQUET_ROOT = DEMO_DIR / "parquet"
STAGED_PARQUET = DEMO_DIR / "staged_trips.parquet"
REF_PARQUET = DEMO_DIR / "reference.parquet"
SQL_FILE = DEMO_DIR / "taxi_analytics.sql"

TSQL_QUERY = """
SELECT TOP 15
    z.Borough AS borough,
    z.Zone AS zone,
    COUNT_BIG(*) AS trip_cnt,
    AVG(CAST(ISNULL(t.passenger_count, 0) AS FLOAT)) AS avg_passengers,
    SUM(CAST(ISNULL(t.fare_amount, 0.0) AS FLOAT)) AS total_fare,
    SUM(CAST(ISNULL(t.tip_amount, 0.0) AS FLOAT)) AS total_tip
FROM dbo.yellow_trips AS t
INNER JOIN dbo.taxi_zones AS z ON t.PULocationID = z.LocationID
GROUP BY z.Borough, z.Zone
ORDER BY total_fare DESC, borough ASC, zone ASC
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
    res = subprocess.run(cmd, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"CLI command failed (exit={res.returncode}): parity {' '.join(args)}")


def _download_file(url: str, dest: Path, label: str) -> None:
    if dest.exists() and dest.stat().st_size > 0:
        print(f"[taxi-demo] Using cached {label}: {dest}")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"[taxi-demo] Downloading {label} from {url} -> {dest}...")
    urllib.request.urlretrieve(url, tmp)
    tmp.replace(dest)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Real NYC TLC Yellow Taxi SQL Server vs. DuckDB + Parquet benchmark."
    )
    parser.add_argument("--password", type=str, default="ParityDemo!2026", help="SQL Server SA password.")
    parser.add_argument(
        "--rows",
        type=int,
        default=1_000_000,
        help="Number of trips to load (default: 1000000; 0 for all rows).",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DEMO_DIR / "cache",
        help="Cache directory for downloaded NYC TLC Parquet/CSV files.",
    )
    args = parser.parse_args()

    if args.rows < 0:
        raise ValueError("--rows must be >= 0.")

    # Preserve cache-dir across clean runs of PARQUET_ROOT/artifacts
    if PARQUET_ROOT.exists():
        shutil.rmtree(PARQUET_ROOT)
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    SQL_FILE.write_text(TSQL_QUERY + "\n", encoding="utf-8")

    # Step 1: Download real NYC TLC data
    print("[taxi-demo] Step 1/5: Preparing NYC TLC Yellow Taxi 2024-01 data...")
    trips_file = args.cache_dir / "yellow_tripdata_2024-01.parquet"
    zones_file = args.cache_dir / "taxi_zone_lookup.csv"
    _download_file(TRIPS_URL, trips_file, "trips Parquet")
    _download_file(ZONES_URL, zones_file, "taxi zones CSV")

    # Stage trips with sequential trip_id watermark
    limit_clause = f"LIMIT {args.rows}" if args.rows > 0 else ""
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(
            f"""
            COPY (
                SELECT
                    ROW_NUMBER() OVER () AS trip_id,
                    CAST(VendorID AS INTEGER) AS VendorID,
                    CAST(tpep_pickup_datetime AS TIMESTAMP) AS tpep_pickup_datetime,
                    CAST(tpep_dropoff_datetime AS TIMESTAMP) AS tpep_dropoff_datetime,
                    CAST(passenger_count AS DOUBLE) AS passenger_count,
                    CAST(trip_distance AS DOUBLE) AS trip_distance,
                    CAST(PULocationID AS INTEGER) AS PULocationID,
                    CAST(DOLocationID AS INTEGER) AS DOLocationID,
                    CAST(fare_amount AS DOUBLE) AS fare_amount,
                    CAST(tip_amount AS DOUBLE) AS tip_amount,
                    CAST(total_amount AS DOUBLE) AS total_amount
                FROM read_parquet({_ql(str(trips_file))})
                {limit_clause}
            ) TO {_ql(str(STAGED_PARQUET))} (FORMAT PARQUET)
            """
        )
        total_trips = int(
            con.execute(f"SELECT COUNT(*) FROM read_parquet({_ql(str(STAGED_PARQUET))})").fetchone()[0]
        )
    finally:
        con.close()

    if total_trips < 2:
        raise RuntimeError(f"Expected at least 2 rows in staged trips, got {total_trips}.")
    cutoff = max(1, min(total_trips - 1, int(total_trips * 0.95)))
    inc_count = total_trips - cutoff

    encoded_pw = quote(args.password, safe="")
    master_uri = f"mssql://sa:{encoded_pw}@localhost:1433/master?trust_server_certificate=yes"
    taxi_uri = f"mssql://sa:{encoded_pw}@localhost:1433/parity_taxi_demo?trust_server_certificate=yes"
    master_conn = _mssql_uri_to_conn_str(master_uri)
    taxi_conn = _mssql_uri_to_conn_str(taxi_uri)

    # Step 2: Load zones + initial 95% trips into SQL Server
    print(f"[taxi-demo] Step 2/5: Loading taxi_zones and {cutoff:,}/{total_trips:,} trips into SQL Server...")
    _wait_for_sql_server(master_conn, timeout_s=60)
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(master_conn)} AS ms_master (TYPE mssql);")
        con.execute(
            "SELECT mssql_exec('ms_master', "
            "'IF DB_ID(''parity_taxi_demo'') IS NULL CREATE DATABASE parity_taxi_demo;')"
        )
        con.execute(f"ATTACH {_ql(taxi_conn)} AS ms (TYPE mssql);")
        con.execute(
            "SELECT mssql_exec('ms', '"
            "IF OBJECT_ID(''dbo.taxi_zones'', ''U'') IS NOT NULL DROP TABLE dbo.taxi_zones; "
            "CREATE TABLE dbo.taxi_zones ("
            "LocationID INT NOT NULL, "
            "Borough VARCHAR(64) NULL, "
            "Zone VARCHAR(128) NULL, "
            "service_zone VARCHAR(64) NULL); "
            "IF OBJECT_ID(''dbo.yellow_trips'', ''U'') IS NOT NULL DROP TABLE dbo.yellow_trips; "
            "CREATE TABLE dbo.yellow_trips ("
            "trip_id BIGINT NOT NULL, "
            "VendorID INT NULL, "
            "tpep_pickup_datetime DATETIME2 NULL, "
            "tpep_dropoff_datetime DATETIME2 NULL, "
            "passenger_count FLOAT NULL, "
            "trip_distance FLOAT NULL, "
            "PULocationID INT NULL, "
            "DOLocationID INT NULL, "
            "fare_amount FLOAT NULL, "
            "tip_amount FLOAT NULL, "
            "total_amount FLOAT NULL);')"
        )
        con.execute("SELECT mssql_refresh_cache('ms')")
        con.execute(
            f"INSERT INTO ms.dbo.taxi_zones (LocationID, Borough, Zone, service_zone) "
            f"SELECT CAST(LocationID AS INTEGER), Borough, Zone, service_zone "
            f"FROM read_csv_auto({_ql(str(zones_file))}, header=true)"
        )
        con.execute(
            f"INSERT INTO ms.dbo.yellow_trips "
            f"SELECT * FROM read_parquet({_ql(str(STAGED_PARQUET))}) WHERE trip_id <= {cutoff}"
        )
    finally:
        con.close()

    # Step 3: Full offload + incremental watermark sync for remaining 5%
    zones_out = PARQUET_ROOT / "taxi_zones"
    trips_out = PARQUET_ROOT / "yellow_trips"
    print(f"\n[taxi-demo] Step 3/5: Full offload + incremental sync ({inc_count:,} trailing rows)...")
    _run_cli("offload", "--source-uri", taxi_uri, "--table", "dbo.taxi_zones", "--out", str(zones_out))
    _run_cli(
        "offload",
        "--source-uri", taxi_uri,
        "--table", "dbo.yellow_trips",
        "--out", str(trips_out),
        "--watermark-col", "trip_id",
    )

    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(taxi_conn)} AS ms (TYPE mssql);")
        con.execute(
            f"INSERT INTO ms.dbo.yellow_trips "
            f"SELECT * FROM read_parquet({_ql(str(STAGED_PARQUET))}) WHERE trip_id > {cutoff}"
        )
    finally:
        con.close()

    _run_cli(
        "offload",
        "--source-uri", taxi_uri,
        "--table", "dbo.yellow_trips",
        "--out", str(trips_out),
        "--watermark-col", "trip_id",
    )

    # Step 4: Time analytical query on live SQL Server
    print("\n[taxi-demo] Step 4/5: Running analytical T-SQL query on live SQL Server via mssql_scan...")
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(taxi_conn)} AS ms (TYPE mssql, READ_ONLY);")
        t0 = time.perf_counter()
        con.execute(
            f"COPY (SELECT * FROM mssql_scan('ms', {_ql(TSQL_QUERY)})) "
            f"TO {_ql(str(REF_PARQUET))} (FORMAT PARQUET)"
        )
        source_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    finally:
        con.close()
    print(f"[taxi-demo] SQL Server live query latency: {source_ms:.3f} ms")

    # Step 5: Verify parity & speedup via parity bench
    print("\n[taxi-demo] Step 5/5: Running parity bench against offloaded Parquet directories...")
    _run_cli(
        "bench",
        "--tsql", str(SQL_FILE),
        "--map", f"dbo.yellow_trips={trips_out}",
        "--map", f"dbo.taxi_zones={zones_out}",
        "--reference", str(REF_PARQUET),
        "--keys", "borough,zone",
        "--tol", "1e-3",
        "--source-ms", str(source_ms),
    )


if __name__ == "__main__":
    main()
