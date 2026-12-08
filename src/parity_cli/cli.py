"""Typer CLI for parity-cli with Rich terminal reporting."""

from __future__ import annotations

from pathlib import Path

import typer
from rich.markup import escape

from parity_cli.benchmark import run_bridge_benchmark
from parity_cli.engine import run_parity_check
from parity_cli.offload import attach_and_offload
from parity_cli.render import (
    console,
    render_benchmark,
    render_offload,
    render_parity_report,
    render_translation,
)
from parity_cli.tsql import translate_tsql_to_duckdb

app = typer.Typer(
    name="parity",
    help="Compare Parquet datasets and bridge T-SQL workloads to DuckDB.",
    no_args_is_help=True,
)


def _read_sql_or_file(sql_or_file: str) -> str:
    candidate = Path(sql_or_file)
    if candidate.is_file():
        return candidate.read_text(encoding="utf-8")
    if sql_or_file.lower().endswith(".sql"):
        raise FileNotFoundError(f"SQL file not found: {sql_or_file}")
    return sql_or_file


def _parse_table_maps(entries: list[str]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for entry in entries:
        if "=" not in entry:
            raise ValueError(f"Invalid --map '{entry}'. Expected format: table=path.parquet")
        tbl, path = entry.split("=", 1)
        tbl, path = tbl.strip(), path.strip()
        if not tbl or not path:
            raise ValueError(f"Invalid --map '{entry}'. Expected non-empty table and path.")
        mapping[tbl] = path
    return mapping


@app.callback()
def main() -> None:
    """Deterministic Parquet dataset parity and offload bridge CLI."""


@app.command("diff")
def diff(
    source: str = typer.Argument(..., help="Source Parquet file or glob path."),
    target: str = typer.Argument(..., help="Target Parquet file or glob path."),
    keys: str = typer.Option(..., "--keys", help="Comma-separated primary key columns."),
    tol: float = typer.Option(1e-6, "--tol", help="Floating-point tolerance."),
    json_out: Path | None = typer.Option(None, "--json-out", help="Write JSON report to path."),
) -> None:
    """Compare SOURCE and TARGET Parquet datasets and report parity."""
    key_columns = [k.strip() for k in keys.split(",") if k.strip()]
    report = run_parity_check(
        source_path=source,
        target_path=target,
        key_columns=key_columns,
        float_tolerance=tol,
    )
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(report.to_json() + "\n", encoding="utf-8")

    render_parity_report(report)
    raise typer.Exit(code=0 if report.is_parity else 1)


@app.command("translate")
def translate(
    tsql_or_file: str = typer.Argument(..., help="Raw T-SQL string or path to a .sql file."),
    table_map: list[str] = typer.Option([], "--map", help="Table mapping table=path.parquet."),
) -> None:
    """Translate T-SQL into DuckDB SQL with optional Parquet table rewriting."""
    try:
        tsql = _read_sql_or_file(tsql_or_file)
        parsed_map = _parse_table_maps(table_map)
    except (OSError, ValueError) as exc:
        console.print(f"[bold red]Error:[/bold red] {escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    result = translate_tsql_to_duckdb(tsql, table_map=parsed_map or None)
    render_translation(result)
    raise typer.Exit(code=1 if result.error else 0)


@app.command("offload")
def offload(
    source_uri: str = typer.Option(..., "--source-uri", help="Source URI (duckdb://, sqlite://, mssql://)."),
    table: str = typer.Option(..., "--table", help="Source table name to export."),
    out: Path = typer.Option(..., "--out", help="Destination directory for Parquet output."),
    watermark_col: str | None = typer.Option(None, "--watermark-col", help="Incremental watermark column."),
    watermark_key: str | None = typer.Option(
        None,
        "--watermark-key",
        help="Optional tie-breaker key column for composite (watermark, key) cursor.",
    ),
    partition_by: str | None = typer.Option(None, "--partition-by", help="Optional partition column."),
) -> None:
    """Offload a source database table to Parquet in full or incremental mode."""
    report = attach_and_offload(
        source_uri=source_uri,
        source_table=table,
        output_dir=out,
        watermark_column=watermark_col,
        partition_by=partition_by,
        watermark_key=watermark_key,
    )
    render_offload(report)
    raise typer.Exit(code=1 if report.error else 0)


@app.command("bench")
def bench(
    tsql_or_file: str = typer.Option(..., "--tsql", help="Raw T-SQL string or path to a .sql file."),
    table_map: list[str] = typer.Option([], "--map", help="Table mapping table=path.parquet."),
    reference: str = typer.Option(..., "--reference", help="Reference Parquet file for parity check."),
    keys: str = typer.Option(..., "--keys", help="Comma-separated primary key columns."),
    tol: float = typer.Option(1e-6, "--tol", help="Floating-point tolerance."),
    source_ms: float = typer.Option(0.0, "--source-ms", help="Optional baseline source latency in ms."),
    json_out: Path | None = typer.Option(None, "--json-out", help="Write JSON benchmark report to path."),
) -> None:
    """Translate T-SQL, run on DuckDB over Parquet, and verify parity against a reference."""
    try:
        tsql = _read_sql_or_file(tsql_or_file)
        parsed_map = _parse_table_maps(table_map)
    except (OSError, ValueError) as exc:
        console.print(f"[bold red]Error:[/bold red] {escape(str(exc))}")
        raise typer.Exit(code=1) from exc

    key_columns = [k.strip() for k in keys.split(",") if k.strip()]
    report = run_bridge_benchmark(
        tsql=tsql,
        table_map=parsed_map,
        reference_parquet=reference,
        key_columns=key_columns,
        float_tolerance=tol,
        source_elapsed_ms=source_ms,
    )
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(report.to_json() + "\n", encoding="utf-8")

    render_benchmark(report)
    ok = report.error is None and report.parity.is_parity
    raise typer.Exit(code=0 if ok else 1)
