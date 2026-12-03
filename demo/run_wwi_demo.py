"""Real-data SQL Server 2022 benchmark restoring Microsoft WideWorldImportersDW-Full.bak."""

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

WWI_BAK_URL = (
    "https://github.com/Microsoft/sql-server-samples/releases/download/"
    "wide-world-importers-v1.0/WideWorldImportersDW-Full.bak"
)
DEMO_DIR = Path("/tmp/parity_wwi_demo")
PARQUET_ROOT = DEMO_DIR / "parquet"
REF_PARQUET = DEMO_DIR / "reference.parquet"
SQL_FILE = DEMO_DIR / "wwi_analytics.sql"
COMPOSE_FILE = Path(__file__).resolve().parent / "docker-compose.yml"
TABLES = ("Fact.Sale", "Dimension.City", "Dimension.Stock Item")

TSQL_QUERY = """
SELECT TOP 15
    c.[State Province] AS state_province,
    i.Color AS color,
    COUNT_BIG(*) AS sale_lines,
    SUM(CAST(ISNULL(s.[Total Excluding Tax], 0.0) AS FLOAT)) AS total_rev,
    SUM(CAST(ISNULL(s.Profit, 0.0) AS FLOAT)) AS total_profit
FROM Fact.Sale AS s
INNER JOIN Dimension.City AS c ON s.[City Key] = c.[City Key]
INNER JOIN Dimension.[Stock Item] AS i ON s.[Stock Item Key] = i.[Stock Item Key]
GROUP BY c.[State Province], i.Color
ORDER BY total_rev DESC, state_province ASC, color ASC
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
        print(f"[wwi-demo] Step 1/5: Using cached backup at {bak_path}")
        return
    bak_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = bak_path.with_suffix(".bak.part")
    print(f"[wwi-demo] Step 1/5: Downloading WideWorldImportersDW-Full.bak -> {bak_path}...")
    urllib.request.urlretrieve(WWI_BAK_URL, tmp_path)
    tmp_path.replace(bak_path)


def _move_clauses_from_bak(container: str, password: str, container_bak: str) -> list[str]:
    raw = _sqlcmd(container, password, f"RESTORE FILELISTONLY FROM DISK = N'{container_bak}';", sep="|")
    filelist: list[tuple[str, str]] = []
    for line in raw.splitlines():
        if "|" not in line:
            continue
        cols = [c.strip() for c in line.split("|")]
        if len(cols) >= 3 and cols[0] and cols[2].upper() in {"D", "L", "F", "S"}:
            filelist.append((cols[0], cols[2].upper()))

    if not filelist:
        filelist = [
            ("WWI_Primary", "D"),
            ("WWI_UserData", "D"),
            ("WWI_Log", "L"),
            ("WWIDW_InMemory_Data_1", "F"),
        ]

    clauses: list[str] = []
    data_idx = 0
    for logical, ftype in filelist:
        if ftype == "D":
            ext = ".mdf" if data_idx == 0 else ".ndf"
            data_idx += 1
        elif ftype == "L":
            ext = ".ldf"
        else:
            ext = ""
        clauses.append(f"MOVE N'{logical}' TO N'/var/opt/mssql/data/{logical}{ext}'")
    return clauses


def _restore_wwi(container: str, password: str, bak_path: Path, force_restore: bool) -> None:
    _wait_for_sqlcmd(container, password, timeout_s=60)
    db_id = _sqlcmd(container, password, "SELECT ISNULL(DB_ID('WideWorldImportersDW'), 0);").strip()
    if db_id != "0" and not force_restore:
        print("[wwi-demo] Step 2/5: WideWorldImportersDW already exists; skipping restore.")
        return

    print(f"[wwi-demo] Step 2/5: Restoring {bak_path.name} into container {container[:12]}...")
    container_bak = "/var/opt/mssql/backup/WideWorldImportersDW-Full.bak"
    subprocess.run(["docker", "exec", container, "mkdir", "-p", "/var/opt/mssql/backup"], check=True)
    subprocess.run(["docker", "cp", str(bak_path), f"{container}:{container_bak}"], check=True)

    move_sql = ", ".join(_move_clauses_from_bak(container, password, container_bak))
    prefix = (
        "ALTER DATABASE [WideWorldImportersDW] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
        if db_id != "0"
        else ""
    )
    restore_sql = (
        f"{prefix}"
        f"RESTORE DATABASE [WideWorldImportersDW] FROM DISK = N'{container_bak}' "
        f"WITH {move_sql}, REPLACE;"
    )
    _sqlcmd(container, password, restore_sql)
    if db_id != "0":
        _sqlcmd(container, password, "ALTER DATABASE [WideWorldImportersDW] SET MULTI_USER;")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Real-data WideWorldImportersDW SQL Server offload & parity benchmark."
    )
    parser.add_argument("--password", type=str, default="ParityDemo!2026", help="SQL Server SA password.")
    parser.add_argument("--container", type=str, default=None, help="Running SQL Server container name/ID.")
    parser.add_argument(
        "--bak-cache",
        type=Path,
        default=DEMO_DIR / "WideWorldImportersDW-Full.bak",
        help="Local cache path for WideWorldImportersDW-Full.bak.",
    )
    parser.add_argument("--force-restore", action="store_true", help="Re-restore database even if present.")
    args = parser.parse_args()

    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    SQL_FILE.write_text(TSQL_QUERY + "\n", encoding="utf-8")

    # Step 1: Download official backup
    _download_bak(args.bak_cache)

    # Step 2: Restore into Docker SQL Server 2022
    container = args.container or _detect_container(COMPOSE_FILE)
    _restore_wwi(container, args.password, args.bak_cache, args.force_restore)

    # Step 3: Offload 3 non-dbo tables (including space in table name) via parity offload
    encoded_pw = quote(args.password, safe="")
    wwi_uri = f"mssql://sa:{encoded_pw}@localhost:1433/WideWorldImportersDW?trust_server_certificate=yes"
    table_map: dict[str, str] = {}

    print("\n[wwi-demo] Step 3/5: Offloading Fact.Sale, Dimension.City, Dimension.Stock Item to Parquet...")
    for tbl in TABLES:
        safe_name = tbl.replace(".", "_").replace(" ", "_")
        out_dir = PARQUET_ROOT / safe_name
        _run_cli("offload", "--source-uri", wwi_uri, "--table", tbl, "--out", str(out_dir))
        table_map[tbl] = str(out_dir)

    # Step 4: Time multi-table analytical T-SQL query on live SQL Server
    print("\n[wwi-demo] Step 4/5: Running star-schema T-SQL query on live SQL Server via mssql_scan...")
    wwi_conn = _mssql_uri_to_conn_str(wwi_uri)
    con = duckdb.connect(database=":memory:")
    try:
        _load_mssql_extension(con)
        con.execute(f"ATTACH {_ql(wwi_conn)} AS wwi (TYPE mssql, READ_ONLY);")
        t0 = time.perf_counter()
        con.execute(
            f"COPY (SELECT * FROM mssql_scan('wwi', {_ql(TSQL_QUERY)})) "
            f"TO {_ql(str(REF_PARQUET))} (FORMAT PARQUET)"
        )
        source_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    finally:
        con.close()
    print(f"[wwi-demo] SQL Server live query latency: {source_ms:.3f} ms")

    # Step 5: Verify parity & speedup via parity bench
    print("\n[wwi-demo] Step 5/5: Running parity bench against offloaded Parquet directories...")
    map_args = [arg for tbl, path in table_map.items() for arg in ("--map", f"{tbl}={path}")]
    _run_cli(
        "bench",
        "--tsql", str(SQL_FILE),
        *map_args,
        "--reference", str(REF_PARQUET),
        "--keys", "state_province,color",
        "--tol", "1e-3",
        "--source-ms", str(source_ms),
    )


if __name__ == "__main__":
    main()
