"""Structured data models for parquet dataset parity reports."""

from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID


def _json_safe(value: Any) -> Any:
    """Convert DuckDB / Python values into strictly JSON-serializable primitives."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    return str(value)


@dataclass
class TypeMismatch:
    """Represents a column whose DuckDB data type differs between source and target."""

    column: str
    source_type: str
    target_type: str


@dataclass
class SchemaParity:
    """Schema comparison summary between source and target datasets."""

    source_columns: dict[str, str]
    target_columns: dict[str, str]
    missing_columns: list[str] = field(default_factory=list)
    extra_columns: list[str] = field(default_factory=list)
    type_mismatches: list[TypeMismatch] = field(default_factory=list)
    shared_columns: list[str] = field(default_factory=list)
    is_match: bool = True


@dataclass
class RowCountParity:
    """Row count and key-presence parity summary."""

    source_count: int
    target_count: int
    only_in_source_count: int
    only_in_target_count: int
    only_in_source_samples: list[dict[str, Any]] = field(default_factory=list)
    only_in_target_samples: list[dict[str, Any]] = field(default_factory=list)
    source_duplicate_keys: int = 0
    target_duplicate_keys: int = 0
    source_duplicate_key_samples: list[dict[str, Any]] = field(default_factory=list)
    target_duplicate_key_samples: list[dict[str, Any]] = field(default_factory=list)
    is_match: bool = True


@dataclass
class ColumnValueMismatch:
    """Mismatch statistics and sample failing rows for a single shared column."""

    column: str
    data_type: str
    is_float_comparison: bool
    mismatch_count: int
    null_mismatch_count: int = 0
    value_mismatch_count: int = 0
    samples: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None


@dataclass
class ValueParity:
    """Row-level value comparison summary across shared non-key columns."""

    compared_columns: list[str] = field(default_factory=list)
    total_mismatched_rows: int = 0
    column_mismatches: dict[str, ColumnValueMismatch] = field(default_factory=dict)
    is_match: bool = True


@dataclass
class ParityReport:
    """Top-level structured report produced by the DuckDB parity engine."""

    source_path: str
    target_path: str
    key_columns: list[str]
    float_tolerance: float
    is_parity: bool
    schema: SchemaParity | None = None
    row_counts: RowCountParity | None = None
    values: ValueParity | None = None
    error: str | None = None
    error_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation of the report."""
        return _json_safe(asdict(self))

    def to_json(self, indent: int = 2) -> str:
        """Serialize the parity report to a formatted JSON string."""
        return json.dumps(self.to_dict(), indent=indent)
