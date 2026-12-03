"""Real-data SQL Server 2022 benchmark restoring Microsoft AdventureWorksDW2022.bak."""

from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import quote
import urllib.request

import duckdb

from parity_cli.offload import _mssql_uri_to_conn_str

AW_BAK_URL = (
    "https://github.com/Microsoft/sql-server-samples/releases/download/"
    "adventureworks/AdventureWorksDW2022.bak"
)
DEMO_DIR = Path("/tmp/parity_aw_demo")
PARQUET_ROOT = DEMO_DIR / "parquet"
REF_PARQUET = DEMO_DIR / "reference.parquet"
SQL_FILE = DEMO_DIR / "aw_analytics.sql"
COMPOSE_FILE = Path(__file__).resolve().parent / "docker-compose.yml"
TABLES = ("dbo.FactInternetSales", "dbo.DimProduct", "dbo.DimSalesTerritory")

TSQL_QUERY = """
SELECT TOP 15
    t.SalesTerritoryRegion AS region,
    p.Color AS color,
    COUNT_BIG(*) AS order_lines,
    SUM(ISNULL(CAST(f.SalesAmount AS FLOAT), 0.0)) AS total_sales,
    SUM(ISNULL(CAST(f.TotalProductCost AS FLOAT), 0.0)) AS total_cost
FROM dbo.FactInternetSales AS f
INNER JOIN dbo.DimProduct AS p ON f.ProductKey = p.ProductKey
INNER JOIN dbo.DimSalesTerritory AS t ON f.SalesTerritoryKey = t.SalesTerritoryKey
GROUP BY t.SalesTerritoryRegion, p.Color
ORDER BY total_sales DESC, region ASC, color ASC
""".strip()


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _load_mssql_extension(con: duckdb.DuckDBPyConnection) -> None:
    try:
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
    except duckdb.Error:
        con.execute("INSTALL mssql; LOAD mssql;")


def _run_cli(*args: str) -> None:
    cmd = [sys.executable, "-c", "from parity_cli.cli import app; app()", *args]
    res = subprocess.run(cmd, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"CLI command failed (exit={res.returncode}): parity {' '.join(args)}")


def _detect_container(compose_file: Path) -> str:
    res = subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "ps", "-q", "sqlserver"],
        capture_output=True,
        text=True,
        check=False,
    )
    cid = res.stdout.strip()
    if not cid:
        raise RuntimeError(
            f"No running 'sqlserver' container found via {compose_file}. "
            "Start it first with: docker compose -f demo/docker-compose.yml up -d"
        )
    return cid


def _sqlcmd(container: str, password: str, query: str, sep: str | None = None) -> str:
    cmd = [
        "docker", "exec", container,
        "/opt/mssql-tools18/bin/sqlcmd",
        "-S", "localhost", "-U", "sa", "-P", password, "-C",
        "-h", "-1", "-W",
    ]
    if sep is not None:
        cmd.extend(["-s", sep])
    cmd.extend(["-Q", f"SET NOCOUNT ON; {query}"])
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"sqlcmd failed: {res.stderr.strip() or res.stdout.strip()}")
    return res.stdout.strip()


def _wait_for_sqlcmd(container: str, password: str, timeout_s: int = 60) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            _sqlcmd(container, password, "SELECT 1;")
            return
        except Exception as exc:
            last_err = exc
            time.sleep(2)
    raise TimeoutError(f"SQL Server in {container} not ready within {timeout_s}s: {last_err}")


def _download_bak(bak_path: Path) -> None:
    if bak_path.exists() and bak_path.stat().st_size > 0:
        print(f"[aw-demo] Step 1/5: Using cached backup at {bak_path}")
        return
    bak_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = bak_path.with_suffix(".bak.part")
    print(f"[aw-demo] Step 1/5: Downloading AdventureWorksDW2022.bak -> {bak_path}...")
    urllib.request.urlretrieve(AW_BAK_URL, tmp_path)
    tmp_path.replace(bak_path)


def _logical_names_from_bak(container: str, password: str, container_bak: str) -> tuple[str, str]:
    raw = _sqlcmd(container, password, f"RESTORE FILELISTONLY FROM DISK = N'{container_bak}';", sep="|")
    data_name, log_name = "AdventureWorksDW2022", "AdventureWorksDW2022_log"
    for line in raw.splitlines():
        cols = [c.strip() for c in line.split("|")]
        if len(cols) >= 4:
            logical, ftype = cols[0], cols[2].upper()
            if ftype == "D":
                data_name = logical
            elif ftype == "L":
                log_name = logical
    return data_name, log_name


def _restore_adventureworks(
    container: str, password: str, bak_path: Path, force_restore: bool
) -> None:
    _wait_for_sqlcmd(container, password, timeout_s=60)
    db_id = _sqlcmd(container, password, "SELECT ISNULL(DB_ID('AdventureWorksDW2022'), 0);").strip()
    if db_id != "0" and not force_restore:
        print("[aw-demo] Step 2/5: AdventureWorksDW2022 already exists; skipping restore.")
        return

    print(f"[aw-demo] Step 2/5: Restoring {bak_path.name} into container {container[:12]}...")
    container_bak = "/var/opt/mssql/backup/AdventureWorksDW2022.bak"
    subprocess.run(["docker", "exec", container, "mkdir", "-p", "/var/opt/mssql/backup"], check=True)
    subprocess.run(["docker", "cp", str(bak_path), f"{container}:{container_bak}"], check=True)

    data_name, log_name = _logical_names_from_bak(container, password, container_bak)
    prefix = (
        "ALTER DATABASE [AdventureWorksDW2022] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
        if db_id != "0"
        else ""
    )
    restore_sql = (
        f"{prefix}"
        f"RESTORE DATABASE [AdventureWorksDW2022] FROM DISK = N'{container_bak}' "
        f"WITH MOVE N'{data_name}' TO N'/var/opt/mssql/data/AdventureWorksDW2022.mdf', "
        f"MOVE N'{log_name}' TO N'/var/opt/mssql/data/AdventureWorksDW2022_log.ldf', "
        f"REPLACE;"
    )
    _sqlcmd(container, password, restore_sql)
    if db_id != "0":
        _sqlcmd(container, password, "ALTER DATABASE [AdventureWorksDW2022] SET MULTI_USER;")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Real-data AdventureWorksDW2022 SQL Server offload & parity benchmark."
    )
    parser.add_argument("--password", type=str, default="ParityDemo!2026", help="SQL Server SA password.")
    parser.add_argument("--container", type=str, default=None, help="Running SQL Server container name/ID.")
    parser.add_argument(
        "--bak-cache",
        type=Path,
        default=DEMO_DIR / "AdventureWorksDW2022.bak",
        help="Local cache path for AdventureWorksDW2022.bak.",
    )
    parser.add_argument("--force-restore", action="store_true", help="Re-restore database even if present.")
    args = parser.parse_args()

    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    SQL_FILE.write_text(TSQL_QUERY + "\n", encoding="utf-8")

    # Step 1: Download official backup
    _download_bak(args.bak_cache)

    # Step 2: Restore into Docker SQL Server 2022
    container = args.container or _detect_container(COMPOSE_FILE)
    _restore_adventureworks(container, args.password, args.bak_cache, args.force_restore)

    # Step 3: Offload 3 star-schema tables via parity offload
    encoded_pw = quote(args.password, safe="")
    aw_uri = f"mssql://sa:{encoded_pw}@localhost:1433/AdventureWorksDW2022?trust_server_certificate=yes"
    table_map: dict[str, str] = {}

    print("\n[aw-demo] Step 3/5: Offloading FactInternetSales, DimProduct, DimSalesTerritory to Parquet...")
    for tbl in TABLES:
        short = tbl.split(".", 1)[-1]
        out_dir = PARQUET_ROOT / short
        _run_cli("offload", "--source-uri", aw_uri, "--table", tbl, "--out", str(out_dir))
        table_map[tbl] = str(out_dir)

    # Step 4: Time multi-table analytical T-SQL query on live SQL Server
    print("\n[aw-demo] Step 4/5: Running star-schema T-SQL query on live SQL Server via mssql_scan...")
    aw_conn = _mssql_uri_to_conn_str(aw_uri)
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(aw_conn)} AS aw (TYPE mssql, READ_ONLY);")
        t0 = time.perf_counter()
        con.execute(
            f"COPY (SELECT * FROM mssql_scan('aw', {_ql(TSQL_QUERY)})) "
            f"TO {_ql(str(REF_PARQUET))} (FORMAT PARQUET)"
        )
        source_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    finally:
        con.close()
    print(f"[aw-demo] SQL Server live query latency: {source_ms:.3f} ms")

    # Step 5: Translate T-SQL & run parity bench
    print("\n[aw-demo] Step 5/5: Translating T-SQL and verifying multi-table parity via parity bench...")
    map_args = [arg for tbl, path in table_map.items() for arg in ("--map", f"{tbl}={path}")]
    _run_cli("translate", str(SQL_FILE), *map_args)
    _run_cli(
        "bench",
        "--tsql", str(SQL_FILE),
        *map_args,
        "--reference", str(REF_PARQUET),
        "--keys", "region,color",
        "--tol", "1e-4",
        "--source-ms", str(source_ms),
    )


if __name__ == "__main__":
    main()
