"""Bridge latency benchmark and parity verification for T-SQL -> DuckDB queries."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from pathlib import Path
import tempfile
import time

import duckdb

from parity_cli.engine import run_parity_check
from parity_cli.models import ParityReport, _json_safe
from parity_cli.tsql import translate_tsql_to_duckdb


@dataclass
class BenchmarkReport:
    """Combined latency and parity report for a T-SQL -> DuckDB bridge run."""

    tsql: str
    duckdb_sql: str
    source_elapsed_ms: float
    duckdb_elapsed_ms: float
    speedup: float
    parity: ParityReport
    error: str | None = None

    def to_json(self, indent: int = 2) -> str:
        """Serialize the benchmark report to a formatted JSON string."""
        return json.dumps(_json_safe(asdict(self)), indent=indent)


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _failed_parity(
    reference_parquet: str,
    target_parquet: str,
    key_columns: list[str],
    float_tolerance: float,
    error: str,
    error_type: str,
) -> ParityReport:
    return ParityReport(
        source_path=reference_parquet,
        target_path=target_parquet,
        key_columns=key_columns,
        float_tolerance=float_tolerance,
        is_parity=False,
        error=error,
        error_type=error_type,
    )


def run_bridge_benchmark(
    tsql: str,
    table_map: dict[str, str],
    reference_parquet: str,
    key_columns: list[str],
    float_tolerance: float = 1e-6,
    source_elapsed_ms: float = 0.0,
) -> BenchmarkReport:
    """Translate T-SQL, run on DuckDB over Parquet, and verify parity against a reference."""
    translation = translate_tsql_to_duckdb(tsql, table_map=table_map)
    if translation.error:
        return BenchmarkReport(
            tsql=tsql,
            duckdb_sql=translation.duckdb_sql,
            source_elapsed_ms=source_elapsed_ms,
            duckdb_elapsed_ms=0.0,
            speedup=0.0,
            parity=_failed_parity(
                reference_parquet,
                "",
                key_columns,
                float_tolerance,
                translation.error,
                "TranslationError",
            ),
            error=translation.error,
        )

    sql_body = translation.duckdb_sql.strip().rstrip(";")
    con: duckdb.DuckDBPyConnection | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="parity_bench_") as tmp_dir:
            temp_out = str(Path(tmp_dir) / "duckdb_output.parquet")
            con = duckdb.connect(database=":memory:")
            t0 = time.perf_counter()
            con.execute(f"COPY ({sql_body}) TO {_ql(temp_out)} (FORMAT PARQUET)")
            duckdb_elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            con.close()
            con = None

            parity = run_parity_check(
                source_path=reference_parquet,
                target_path=temp_out,
                key_columns=key_columns,
                float_tolerance=float_tolerance,
            )
            speedup = (
                round(source_elapsed_ms / duckdb_elapsed_ms, 3)
                if source_elapsed_ms > 0 and duckdb_elapsed_ms > 0
                else 0.0
            )
            return BenchmarkReport(
                tsql=tsql,
                duckdb_sql=translation.duckdb_sql,
                source_elapsed_ms=source_elapsed_ms,
                duckdb_elapsed_ms=duckdb_elapsed_ms,
                speedup=speedup,
                parity=parity,
                error=parity.error,
            )
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        return BenchmarkReport(
            tsql=tsql,
            duckdb_sql=translation.duckdb_sql,
            source_elapsed_ms=source_elapsed_ms,
            duckdb_elapsed_ms=0.0,
            speedup=0.0,
            parity=_failed_parity(
                reference_parquet,
                "",
                key_columns,
                float_tolerance,
                err_msg,
                type(exc).__name__,
            ),
            error=err_msg,
        )
    finally:
        if con is not None:
            con.close()
