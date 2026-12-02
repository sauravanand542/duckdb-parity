"""parity-cli: Deterministic DuckDB Parquet parity checker and T-SQL offload bridge."""

from parity_cli.benchmark import BenchmarkReport, run_bridge_benchmark
from parity_cli.engine import run_parity_check
from parity_cli.models import (
    ColumnValueMismatch,
    ParityReport,
    RowCountParity,
    SchemaParity,
    TypeMismatch,
    ValueParity,
)
from parity_cli.offload import OffloadReport, attach_and_offload, offload_to_parquet
from parity_cli.tsql import TranslationResult, translate_tsql_to_duckdb

__all__ = [
    "BenchmarkReport",
    "ColumnValueMismatch",
    "OffloadReport",
    "ParityReport",
    "RowCountParity",
    "SchemaParity",
    "TranslationResult",
    "TypeMismatch",
    "ValueParity",
    "attach_and_offload",
    "offload_to_parquet",
    "run_bridge_benchmark",
    "run_parity_check",
    "translate_tsql_to_duckdb",
]

__version__ = "0.1.0"
