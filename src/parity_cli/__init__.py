"""parity-cli: Deterministic DuckDB-powered Parquet dataset parity checker."""

from parity_cli.engine import run_parity_check
from parity_cli.models import (
    ColumnValueMismatch,
    ParityReport,
    RowCountParity,
    SchemaParity,
    TypeMismatch,
    ValueParity,
)

__all__ = [
    "ColumnValueMismatch",
    "ParityReport",
    "RowCountParity",
    "SchemaParity",
    "TypeMismatch",
    "ValueParity",
    "run_parity_check",
]

__version__ = "0.1.0"
