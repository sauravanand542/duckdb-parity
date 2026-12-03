"""Deterministic T-SQL to DuckDB SQL translator powered by sqlglot."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError


@dataclass
class TranslationResult:
    """Structured result from translating a T-SQL query into DuckDB SQL."""

    source_tsql: str
    duckdb_sql: str = ""
    rewritten_tables: dict[str, str] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    error: str | None = None

    def to_json(self, indent: int = 2) -> str:
        """Serialize the translation result to a formatted JSON string."""
        return json.dumps(asdict(self), indent=indent)


def _normalize_table_map(table_map: dict[str, str]) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for raw_key, path in table_map.items():
        key = raw_key.strip().lower()
        if not key:
            continue
        candidate = Path(path)
        if candidate.is_dir():
            path = str(candidate / "**" / "*.parquet")
        normalized[key] = path
    return normalized


def _resolve_table_path(
    table: exp.Table,
    normalized_map: dict[str, str],
) -> tuple[str, str] | None:
    """Match an exp.Table AST node against table_map (case-insensitive, optional dbo.)."""
    parts = [p for p in (table.catalog, table.db, table.name) if p]
    if not parts:
        return None
    qualified = ".".join(parts)
    q_lower = qualified.lower()

    if q_lower in normalized_map:
        return qualified, normalized_map[q_lower]

    if not table.catalog:
        name_lower = table.name.lower()
        if table.db.lower() == "dbo" and name_lower in normalized_map:
            return qualified, normalized_map[name_lower]
        if not table.db and f"dbo.{name_lower}" in normalized_map:
            return qualified, normalized_map[f"dbo.{name_lower}"]

    return None


def translate_tsql_to_duckdb(
    tsql: str,
    table_map: dict[str, str] | None = None,
) -> TranslationResult:
    """Parse T-SQL and emit deterministic DuckDB SQL with optional Parquet table rewriting."""
    if not tsql or not tsql.strip():
        return TranslationResult(
            source_tsql=tsql,
            error="T-SQL input is empty.",
        )

    rewritten_tables: dict[str, str] = {}
    warnings: list[str] = []
    normalized_map = _normalize_table_map(table_map or {})

    try:
        tree = sqlglot.parse_one(tsql, read="tsql")
        cte_names = {
            cte.alias_or_name.lower()
            for cte in tree.find_all(exp.CTE)
            if cte.alias_or_name
        }

        for dt in tree.find_all(exp.DataType):
            if dt.this == exp.DataType.Type.FLOAT:
                # T-SQL FLOAT (default 53-bit) is 64-bit IEEE double, whereas DuckDB FLOAT is 32-bit REAL.
                params = dt.expressions
                precision = None
                if params and isinstance(params[0], exp.DataTypeParam) and params[0].this.is_int:
                    precision = int(params[0].this.name)
                if precision is None or precision > 24:
                    dt.set("this", exp.DataType.Type.DOUBLE)
                    dt.set("expressions", [])

        for table in list(tree.find_all(exp.Table)):
            if not table.name:
                continue
            if not table.catalog and not table.db and table.name.lower() in cte_names:
                continue

            matched = _resolve_table_path(table, normalized_map) if normalized_map else None
            if matched is not None:
                orig_name, parquet_path = matched
                parquet_fn = exp.Anonymous(
                    this="read_parquet",
                    expressions=[exp.Literal.string(parquet_path)],
                )
                table.replace(exp.Table(this=parquet_fn, alias=table.args.get("alias")))
                rewritten_tables[orig_name] = parquet_path
            elif normalized_map:
                parts = [p for p in (table.catalog, table.db, table.name) if p]
                warnings.append(f"Unmapped table kept as-is: {'.'.join(parts)}")

        duckdb_sql = tree.sql(dialect="duckdb", normalize_functions="lower")
        return TranslationResult(
            source_tsql=tsql,
            duckdb_sql=duckdb_sql,
            rewritten_tables=rewritten_tables,
            warnings=warnings,
        )
    except SqlglotError as exc:
        return TranslationResult(
            source_tsql=tsql,
            rewritten_tables=rewritten_tables,
            warnings=warnings,
            error=f"{type(exc).__name__}: {exc}",
        )
