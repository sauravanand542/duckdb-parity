"""Incremental Parquet offloader with watermark sync for DuckDB-attached tables."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from decimal import Decimal
import json
import math
from pathlib import Path
import time
from urllib.parse import parse_qs, unquote, urlparse
from uuid import UUID

import duckdb

from parity_cli.models import _json_safe


@dataclass
class OffloadReport:
    """Structured report produced by a Parquet offload run."""

    source_table: str
    output_dir: str
    mode: str
    rows_exported: int = 0
    files_written: list[str] = field(default_factory=list)
    watermark_column: str | None = None
    watermark_key: str | None = None
    previous_watermark: object | None = None
    previous_watermark_key: object | None = None
    new_watermark: object | None = None
    new_watermark_key: object | None = None
    elapsed_ms: float = 0.0
    error: str | None = None

    def to_json(self, indent: int = 2) -> str:
        """Serialize the offload report to a formatted JSON string."""
        return json.dumps(_json_safe(asdict(self)), indent=indent)


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_literal(value: object) -> str:
    """Format a Python/DuckDB scalar into a safe SQL literal for predicate filters."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, Decimal)):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Non-finite float watermark value is not supported: {value}")
        return repr(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP {_ql(value.isoformat(sep=' '))}"
    if isinstance(value, date):
        return f"DATE {_ql(value.isoformat())}"
    if isinstance(value, UUID):
        return _ql(str(value))
    return _ql(str(value))


def _quote_table_ref(table_name: str) -> str:
    return ".".join(_qi(p.strip()) for p in table_name.split(".") if p.strip())


def _mssql_uri_to_conn_str(uri: str) -> str:
    """Convert mssql:// or sqlserver:// URI into DuckDB ADO.NET connection string."""
    lower = uri.strip().lower()
    if not lower.startswith(("mssql://", "sqlserver://")):
        if "server=" in lower:
            return uri
        raise ValueError(f"Invalid SQL Server URI or connection string: {uri}")

    parsed = urlparse(uri)
    host, port = parsed.hostname or "localhost", parsed.port or 1433
    database = unquote(parsed.path.lstrip("/")) or "master"
    user, password = unquote(parsed.username or ""), unquote(parsed.password or "")
    qparams = {k.lower(): [v.lower() for v in vals] for k, vals in parse_qs(parsed.query).items()}
    trust_vals = qparams.get("trust_server_certificate") or qparams.get("trustservercertificate") or []
    trust = "no" if any(v in ("no", "false", "0") for v in trust_vals) else "yes"
    return f"Server={host},{port};Database={database};User Id={user};Password={password};TrustServerCertificate={trust}"


def _next_part_index(existing_files: list[Path]) -> int:
    max_idx = -1
    for path in existing_files:
        if path.stem.startswith("part_"):
            token = path.stem[5:].split("_", 1)[0]
            if token.isdigit():
                max_idx = max(max_idx, int(token))
    return max(max_idx + 1, len(existing_files))


def _export_relation(
    con: duckdb.DuckDBPyConnection,
    relation_sql: str,
    output_dir: Path,
    part_idx: int,
    partition_by: str | None,
    append: bool,
) -> list[str]:
    if partition_by:
        before = set(output_dir.rglob("*.parquet"))
        append_opt = ", APPEND TRUE" if append else ""
        con.execute(
            f"COPY {relation_sql} TO {_ql(str(output_dir))} "
            f"(FORMAT PARQUET, PARTITION_BY ({_qi(partition_by)}){append_opt}, "
            f"FILENAME_PATTERN 'part_{part_idx:04d}_{{uuid}}')"
        )
        return sorted(str(p) for p in (set(output_dir.rglob("*.parquet")) - before))

    target_file = output_dir / f"part_{part_idx:04d}.parquet"
    con.execute(f"COPY {relation_sql} TO {_ql(str(target_file))} (FORMAT PARQUET)")
    return [str(target_file)]


def _read_checkpoint(
    con: duckdb.DuckDBPyConnection, relation_sql: str, wm_sql: str, wk_sql: str | None
) -> tuple[object | None, object | None]:
    if wk_sql is None:
        return con.execute(f"SELECT MAX({wm_sql}) FROM {relation_sql}").fetchone()[0], None
    row = con.execute(
        f"SELECT {wm_sql}, {wk_sql} FROM {relation_sql} "
        f"WHERE {wm_sql} IS NOT NULL AND {wk_sql} IS NOT NULL "
        f"ORDER BY {wm_sql} DESC, {wk_sql} DESC LIMIT 1"
    ).fetchone()
    return (row[0], row[1]) if row is not None else (None, None)


def offload_to_parquet(
    con: duckdb.DuckDBPyConnection,
    source_table: str,
    output_dir: Path,
    watermark_column: str | None = None,
    partition_by: str | None = None,
    watermark_key: str | None = None,
) -> OffloadReport:
    """Export a DuckDB table/view to Parquet in full or incremental watermark mode."""
    start = time.perf_counter()
    output_dir = Path(output_dir)
    mode = "full"

    def _ms() -> float:
        return round((time.perf_counter() - start) * 1000.0, 3)

    if watermark_key and not watermark_column:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode=mode,
            watermark_column=watermark_column, watermark_key=watermark_key,
            elapsed_ms=_ms(), error="ValueError: watermark_key requires watermark_column to be specified.",
        )

    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        existing_files = sorted(output_dir.rglob("*.parquet"))
        table_sql = _quote_table_ref(source_table)
        wm_sql = _qi(watermark_column) if watermark_column else None
        wk_sql = _qi(watermark_key) if watermark_key else None

        if wm_sql and existing_files:
            mode = "incremental"
            glob_sql = f"read_parquet({_ql(str(output_dir / '**' / '*.parquet'))})"
            prev_wm, prev_wk = _read_checkpoint(con, glob_sql, wm_sql, wk_sql)

            if prev_wm is not None and wk_sql is not None and prev_wk is not None:
                w_lit, k_lit = _sql_literal(prev_wm), _sql_literal(prev_wk)
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE _parity_offload_delta AS SELECT * FROM {table_sql} "
                    f"WHERE ({wm_sql} > {w_lit}) OR ({wm_sql} = {w_lit} AND {wk_sql} > {k_lit})"
                )
            elif prev_wm is not None and wk_sql is None:
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE _parity_offload_delta AS "
                    f"SELECT * FROM {table_sql} WHERE {wm_sql} > {_sql_literal(prev_wm)}"
                )
            else:
                con.execute(f"CREATE OR REPLACE TEMP TABLE _parity_offload_delta AS SELECT * FROM {table_sql}")

            rows_exported = int(con.execute("SELECT COUNT(*) FROM _parity_offload_delta").fetchone()[0])
            if rows_exported == 0:
                return OffloadReport(
                    source_table=source_table, output_dir=str(output_dir), mode=mode,
                    rows_exported=0, files_written=[], watermark_column=watermark_column,
                    watermark_key=watermark_key, previous_watermark=prev_wm,
                    previous_watermark_key=prev_wk, new_watermark=prev_wm,
                    new_watermark_key=prev_wk, elapsed_ms=_ms(),
                )

            new_wm, new_wk = _read_checkpoint(con, "_parity_offload_delta", wm_sql, wk_sql)
            files_written = _export_relation(
                con, "_parity_offload_delta", output_dir, _next_part_index(existing_files), partition_by, append=True
            )
            return OffloadReport(
                source_table=source_table, output_dir=str(output_dir), mode=mode,
                rows_exported=rows_exported, files_written=files_written,
                watermark_column=watermark_column, watermark_key=watermark_key,
                previous_watermark=prev_wm, previous_watermark_key=prev_wk,
                new_watermark=new_wm if new_wm is not None else prev_wm,
                new_watermark_key=new_wk if new_wk is not None else prev_wk, elapsed_ms=_ms(),
            )

        rows_exported = int(con.execute(f"SELECT COUNT(*) FROM {table_sql}").fetchone()[0])
        new_wm, new_wk = _read_checkpoint(con, table_sql, wm_sql, wk_sql) if wm_sql else (None, None)
        for stale_file in existing_files:
            stale_file.unlink(missing_ok=True)
        files_written = _export_relation(
            con, table_sql, output_dir, part_idx=0, partition_by=partition_by, append=False
        )
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode="full",
            rows_exported=rows_exported, files_written=files_written,
            watermark_column=watermark_column, watermark_key=watermark_key,
            new_watermark=new_wm, new_watermark_key=new_wk, elapsed_ms=_ms(),
        )
    except Exception as exc:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode=mode,
            watermark_column=watermark_column, watermark_key=watermark_key,
            elapsed_ms=_ms(), error=f"{type(exc).__name__}: {exc}",
        )


def attach_and_offload(
    source_uri: str,
    source_table: str,
    output_dir: Path,
    watermark_column: str | None = None,
    partition_by: str | None = None,
    watermark_key: str | None = None,
) -> OffloadReport:
    """Attach a duckdb://, sqlite://, or mssql:// source and offload a table to Parquet."""
    start = time.perf_counter()
    if watermark_key and not watermark_column:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode="full",
            watermark_column=watermark_column, watermark_key=watermark_key,
            elapsed_ms=round((time.perf_counter() - start) * 1000.0, 3),
            error="ValueError: watermark_key requires watermark_column to be specified.",
        )

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con = duckdb.connect(database=":memory:")
        if source_uri.startswith("duckdb://"):
            target = source_uri[len("duckdb://") :]
            if target and target != ":memory:":
                con.execute(f"ATTACH {_ql(target)} AS src_db (READ_ONLY); USE src_db;")
        elif source_uri.startswith("sqlite://"):
            target = source_uri[len("sqlite://") :]
            con.execute("INSTALL sqlite; LOAD sqlite;")
            con.execute(f"ATTACH {_ql(target)} AS src_db (TYPE SQLITE, READ_ONLY); USE src_db;")
        elif source_uri.lower().startswith(("mssql://", "sqlserver://")) or "server=" in source_uri.lower():
            try:
                con.execute("INSTALL mssql FROM community; LOAD mssql;")
            except duckdb.Error:
                con.execute("INSTALL mssql; LOAD mssql;")
            conn_str = _mssql_uri_to_conn_str(source_uri)
            con.execute(f"ATTACH {_ql(conn_str)} AS src_db (TYPE mssql, READ_ONLY); USE src_db;")
            if "." not in source_table:
                try:
                    con.execute(f"SELECT 1 FROM {_quote_table_ref(source_table)} LIMIT 0")
                except duckdb.Error:
                    source_table = f"dbo.{source_table}"
        else:
            raise ValueError(
                f"Unsupported source URI scheme: {source_uri}. Expected duckdb://, sqlite://, or mssql://."
            )

        return offload_to_parquet(
            con=con, source_table=source_table, output_dir=Path(output_dir),
            watermark_column=watermark_column, partition_by=partition_by, watermark_key=watermark_key,
        )
    except Exception as exc:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode="full",
            watermark_column=watermark_column, watermark_key=watermark_key,
            elapsed_ms=round((time.perf_counter() - start) * 1000.0, 3),
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        if con is not None:
            con.close()
