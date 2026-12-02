"""Typer CLI for parity-cli with Rich terminal reporting."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from parity_cli.engine import run_parity_check
from parity_cli.models import ParityReport, SchemaParity

app = typer.Typer(
    name="parity",
    help="Compare two Parquet datasets with deterministic DuckDB SQL.",
    no_args_is_help=True,
)
console = Console()


def _status_badge(passed: bool) -> str:
    return "[bold green]PASS[/bold green]" if passed else "[bold red]FAIL[/bold red]"


def _format_sample(sample: dict[str, Any]) -> str:
    keys_part = ", ".join(f"{k}={v}" for k, v in sample["keys"].items())
    return (
        f"{keys_part}: {sample['source_value']} -> {sample['target_value']} "
        f"({sample['category']})"
    )


def _render_schema_mismatches(schema: SchemaParity) -> None:
    if schema.missing_columns:
        cols = ", ".join(escape(c) for c in schema.missing_columns)
        console.print(f"[bold red]Missing columns (in source only):[/bold red] {cols}")
    if schema.extra_columns:
        cols = ", ".join(escape(c) for c in schema.extra_columns)
        console.print(f"[bold yellow]Extra columns (in target only):[/bold yellow] {cols}")
    if schema.type_mismatches:
        tm_table = Table(title="Schema Type Mismatches", show_header=True, header_style="bold red")
        tm_table.add_column("Column", style="bold")
        tm_table.add_column("Source Type")
        tm_table.add_column("Target Type")
        for tm in schema.type_mismatches:
            tm_table.add_row(escape(tm.column), escape(tm.source_type), escape(tm.target_type))
        console.print(tm_table)


def _render_report(report: ParityReport) -> None:
    """Render a concise color-coded parity summary table using Rich."""
    overall = "[bold green]PARITY PASS[/bold green]" if report.is_parity else "[bold red]PARITY FAIL[/bold red]"
    keys_str = escape(",".join(report.key_columns))
    console.print(
        f"\n{overall}  [dim]{escape(report.source_path)}[/dim] vs [dim]{escape(report.target_path)}[/dim] "
        f"(keys={keys_str}, tol={report.float_tolerance})"
    )

    if report.error:
        err_type = escape(report.error_type or "Error")
        console.print(f"[bold red]Error ({err_type}):[/bold red] {escape(report.error)}")

    table = Table(title="Parity Summary", show_header=True, header_style="bold cyan")
    table.add_column("Check", style="bold")
    table.add_column("Status", justify="center")
    table.add_column("Details")

    if report.schema is not None:
        s = report.schema
        details = (
            f"shared={len(s.shared_columns)}, missing={len(s.missing_columns)}, "
            f"extra={len(s.extra_columns)}, type_mismatches={len(s.type_mismatches)}"
        )
        table.add_row("Schema", _status_badge(s.is_match), details)

    if report.row_counts is not None:
        rc = report.row_counts
        details = (
            f"source={rc.source_count}, target={rc.target_count}, "
            f"only_in_source={rc.only_in_source_count}, only_in_target={rc.only_in_target_count}"
        )
        if rc.source_duplicate_keys or rc.target_duplicate_keys:
            details += (
                f", dup_src={rc.source_duplicate_keys}, dup_tgt={rc.target_duplicate_keys}"
            )
        table.add_row("Row Counts", _status_badge(rc.is_match), details)

    if report.values is not None:
        v = report.values
        details = (
            f"compared_cols={len(v.compared_columns)}, "
            f"mismatched_cols={len(v.column_mismatches)}, "
            f"mismatched_rows={v.total_mismatched_rows}"
        )
        table.add_row("Values", _status_badge(v.is_match), details)

    console.print(table)

    if report.schema is not None and not report.schema.is_match:
        _render_schema_mismatches(report.schema)

    if report.values and report.values.column_mismatches:
        col_table = Table(title="Column Mismatches", show_header=True, header_style="bold yellow")
        col_table.add_column("Column", style="bold")
        col_table.add_column("Type")
        col_table.add_column("Mismatches", justify="right")
        col_table.add_column("Null Mismatches", justify="right")
        col_table.add_column("Sample Failure")

        for col_name, cm in report.values.column_mismatches.items():
            raw_sample = cm.error or (_format_sample(cm.samples[0]) if cm.samples else "-")
            col_table.add_row(
                escape(col_name),
                escape(cm.data_type),
                str(cm.mismatch_count),
                str(cm.null_mismatch_count),
                escape(raw_sample),
            )
        console.print(col_table)


@app.callback()
def main() -> None:
    """Deterministic Parquet dataset parity CLI."""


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

    _render_report(report)
    raise typer.Exit(code=0 if report.is_parity else 1)
