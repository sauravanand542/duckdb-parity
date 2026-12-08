"""Rich terminal rendering helpers for parity-cli."""

from __future__ import annotations

from typing import Any

from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table

from parity_cli.benchmark import BenchmarkReport
from parity_cli.models import ParityReport, SchemaParity
from parity_cli.offload import OffloadReport
from parity_cli.tsql import TranslationResult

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


def render_parity_report(report: ParityReport) -> None:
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
            details += f", dup_src={rc.source_duplicate_keys}, dup_tgt={rc.target_duplicate_keys}"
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


def render_translation(result: TranslationResult) -> None:
    """Render T-SQL -> DuckDB translation output using Rich."""
    if result.error:
        console.print(f"[bold red]Translation Error:[/bold red] {escape(result.error)}")
        return
    console.print(Panel(escape(result.duckdb_sql), title="Translated DuckDB SQL", border_style="cyan"))
    if result.rewritten_tables:
        for tbl, path in result.rewritten_tables.items():
            console.print(f"[dim]Mapped table:[/dim] {escape(tbl)} -> {escape(path)}")
    for warning in result.warnings:
        console.print(f"[yellow]Warning:[/yellow] {escape(warning)}")


def render_offload(report: OffloadReport) -> None:
    """Render Parquet offload summary using Rich."""
    if report.error:
        console.print(f"[bold red]Offload Error:[/bold red] {escape(report.error)}")
        return
    table = Table(title="Parquet Offload Summary", show_header=True, header_style="bold cyan")
    table.add_column("Field", style="bold")
    table.add_column("Value")
    table.add_row("Source Table", escape(report.source_table))
    table.add_row("Output Dir", escape(report.output_dir))
    table.add_row("Mode", escape(report.mode))
    table.add_row("Rows Exported", str(report.rows_exported))
    table.add_row("Files Written", str(len(report.files_written)))
    if report.watermark_column:
        table.add_row("Watermark Column", escape(report.watermark_column))
        if report.watermark_key:
            table.add_row("Watermark Key", escape(report.watermark_key))
            prev_cp = (
                f"({report.previous_watermark}, {report.previous_watermark_key})"
                if report.previous_watermark is not None
                else "None"
            )
            new_cp = (
                f"({report.new_watermark}, {report.new_watermark_key})"
                if report.new_watermark is not None
                else "None"
            )
            table.add_row("Previous Checkpoint", escape(prev_cp))
            table.add_row("New Checkpoint", escape(new_cp))
        else:
            table.add_row("Previous Watermark", escape(str(report.previous_watermark)))
            table.add_row("New Watermark", escape(str(report.new_watermark)))
    table.add_row("Elapsed", f"{report.elapsed_ms:.3f} ms")
    console.print(table)


def render_benchmark(report: BenchmarkReport) -> None:
    """Render translated SQL, DuckDB latency, and parity summary using Rich."""
    if report.duckdb_sql:
        console.print(Panel(escape(report.duckdb_sql), title="Translated DuckDB SQL", border_style="cyan"))

    lat_table = Table(title="Bridge Latency", show_header=True, header_style="bold magenta")
    lat_table.add_column("Metric", style="bold")
    lat_table.add_column("Value", justify="right")
    lat_table.add_row("DuckDB Latency", f"{report.duckdb_elapsed_ms:.3f} ms")
    if report.source_elapsed_ms > 0:
        lat_table.add_row("Source Latency", f"{report.source_elapsed_ms:.3f} ms")
        lat_table.add_row("Speedup", f"{report.speedup:.2f}x")
    console.print(lat_table)
    render_parity_report(report.parity)
