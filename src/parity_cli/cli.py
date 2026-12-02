"""Typer CLI for parity-cli with Rich terminal reporting."""

from __future__ import annotations

from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from parity_cli.engine import run_parity_check
from parity_cli.models import ParityReport

app = typer.Typer(
    name="parity",
    help="Compare two Parquet datasets with deterministic DuckDB SQL.",
    no_args_is_help=True,
)
console = Console()


def _status_badge(passed: bool) -> str:
    return "[bold green]PASS[/bold green]" if passed else "[bold red]FAIL[/bold red]"


def _render_report(report: ParityReport) -> None:
    """Render a concise color-coded parity summary table using Rich."""
    overall = "[bold green]PARITY PASS[/bold green]" if report.is_parity else "[bold red]PARITY FAIL[/bold red]"
    console.print(
        f"\n{overall}  [dim]{report.source_path}[/dim] vs [dim]{report.target_path}[/dim] "
        f"(keys={','.join(report.key_columns)}, tol={report.float_tolerance})"
    )

    if report.error:
        console.print(f"[bold red]Error ({report.error_type or 'Error'}):[/bold red] {report.error}")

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

    if report.values and report.values.column_mismatches:
        col_table = Table(title="Column Mismatches", show_header=True, header_style="bold yellow")
        col_table.add_column("Column", style="bold")
        col_table.add_column("Type")
        col_table.add_column("Mismatches", justify="right")
        col_table.add_column("Null Mismatches", justify="right")
        col_table.add_column("Sample Failure")

        for col_name, cm in report.values.column_mismatches.items():
            sample_str = cm.error or (str(cm.samples[0]) if cm.samples else "-")
            col_table.add_row(
                col_name,
                cm.data_type,
                str(cm.mismatch_count),
                str(cm.null_mismatch_count),
                sample_str,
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
