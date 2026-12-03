"""Incremental Parquet offloader with watermark sync for DuckDB-attached tables."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
from pathlib import Path
import time
from urllib.parse import parse_qs, unquote, urlparse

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
    previous_watermark: object | None = None
    new_watermark: object | None = None
    elapsed_ms: float = 0.0
    error: str | None = None

    def to_json(self, indent: int = 2) -> str:
        """Serialize the offload report to a formatted JSON string."""
        return json.dumps(_json_safe(asdict(self)), indent=indent)


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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
    host = parsed.hostname or "localhost"
    port = parsed.port or 1433
    database = unquote(parsed.path.lstrip("/")) or "master"
    user = unquote(parsed.username or "")
    password = unquote(parsed.password or "")

    query_params = {k.lower(): [v.lower() for v in vals] for k, vals in parse_qs(parsed.query).items()}
    trust_vals = query_params.get("trust_server_certificate") or query_params.get("trustservercertificate") or []
    trust = "no" if any(v in ("no", "false", "0") for v in trust_vals) else "yes"

    return (
        f"Server={host},{port};Database={database};"
        f"User Id={user};Password={password};TrustServerCertificate={trust}"
    )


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


def offload_to_parquet(
    con: duckdb.DuckDBPyConnection,
    source_table: str,
    output_dir: Path,
    watermark_column: str | None = None,
    partition_by: str | None = None,
) -> OffloadReport:
    """Export a DuckDB table/view to Parquet in full or incremental watermark mode."""
    start = time.perf_counter()
    output_dir = Path(output_dir)
    mode = "full"

    def _ms() -> float:
        return round((time.perf_counter() - start) * 1000.0, 3)

    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        existing_files = sorted(output_dir.rglob("*.parquet"))
        table_sql = _quote_table_ref(source_table)
        wm_sql = _qi(watermark_column) if watermark_column else None

        if watermark_column and existing_files:
            mode = "incremental"
            glob_path = str(output_dir / "**" / "*.parquet")
            prev_wm = con.execute(f"SELECT MAX({wm_sql}) FROM read_parquet({_ql(glob_path)})").fetchone()[0]

            if prev_wm is not None:
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE _parity_offload_delta AS "
                    f"SELECT * FROM {table_sql} WHERE {wm_sql} > ?",
                    [prev_wm],
                )
            else:
                con.execute(f"CREATE OR REPLACE TEMP TABLE _parity_offload_delta AS SELECT * FROM {table_sql}")

            rows_raw, max_wm = con.execute(f"SELECT COUNT(*), MAX({wm_sql}) FROM _parity_offload_delta").fetchone()
            rows_exported = int(rows_raw)
            if rows_exported == 0:
                return OffloadReport(
                    source_table=source_table, output_dir=str(output_dir), mode=mode,
                    rows_exported=0, files_written=[], watermark_column=watermark_column,
                    previous_watermark=prev_wm, new_watermark=prev_wm, elapsed_ms=_ms(),
                )

            part_idx = _next_part_index(existing_files)
            files_written = _export_relation(
                con, "_parity_offload_delta", output_dir, part_idx, partition_by, append=True
            )
            return OffloadReport(
                source_table=source_table, output_dir=str(output_dir), mode=mode,
                rows_exported=rows_exported, files_written=files_written,
                watermark_column=watermark_column, previous_watermark=prev_wm,
                new_watermark=max_wm if max_wm is not None else prev_wm, elapsed_ms=_ms(),
            )

        if wm_sql:
            rows_raw, new_wm = con.execute(f"SELECT COUNT(*), MAX({wm_sql}) FROM {table_sql}").fetchone()
            rows_exported = int(rows_raw)
        else:
            rows_exported = int(con.execute(f"SELECT COUNT(*) FROM {table_sql}").fetchone()[0])
            new_wm = None

        for stale_file in existing_files:
            stale_file.unlink(missing_ok=True)

        files_written = _export_relation(
            con, table_sql, output_dir, part_idx=0, partition_by=partition_by, append=False
        )
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode="full",
            rows_exported=rows_exported, files_written=files_written,
            watermark_column=watermark_column, previous_watermark=None,
            new_watermark=new_wm, elapsed_ms=_ms(),
        )
    except Exception as exc:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode=mode,
            watermark_column=watermark_column, elapsed_ms=_ms(), error=f"{type(exc).__name__}: {exc}",
        )


def attach_and_offload(
    source_uri: str,
    source_table: str,
    output_dir: Path,
    watermark_column: str | None = None,
    partition_by: str | None = None,
) -> OffloadReport:
    """Attach a duckdb://, sqlite://, or mssql:// source and offload a table to Parquet."""
    start = time.perf_counter()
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
            watermark_column=watermark_column, partition_by=partition_by,
        )
    except Exception as exc:
        return OffloadReport(
            source_table=source_table, output_dir=str(output_dir), mode="full",
            watermark_column=watermark_column,
            elapsed_ms=round((time.perf_counter() - start) * 1000.0, 3),
            error=f"{type(exc).__name__}: {exc}",
        )
    finally:
        if con is not None:
            con.close()
