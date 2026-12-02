"""Deterministic DuckDB SQL parity engine for comparing Parquet datasets."""

from __future__ import annotations

import math

import duckdb

from parity_cli.models import (
    ColumnValueMismatch,
    ParityReport,
    RowCountParity,
    SchemaParity,
    TypeMismatch,
    ValueParity,
)

_FLOAT_BASE_TYPES = frozenset({"FLOAT", "REAL", "FLOAT4", "DOUBLE", "FLOAT8", "DECIMAL", "NUMERIC"})
_INT_BASE_TYPES = frozenset(
    {
        "TINYINT", "SMALLINT", "INTEGER", "INT", "INT1", "INT2", "INT4",
        "BIGINT", "INT8", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
    }
)
_SAMPLE_LIMIT = 5


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _base_type(duckdb_type: str) -> str:
    return duckdb_type.split("(", 1)[0].strip().upper()


def _is_float_type(duckdb_type: str) -> bool:
    return _base_type(duckdb_type) in _FLOAT_BASE_TYPES


def _is_numeric_type(duckdb_type: str) -> bool:
    base = _base_type(duckdb_type)
    return base in _FLOAT_BASE_TYPES or base in _INT_BASE_TYPES


def _build_key_join_condition(key_columns: list[str]) -> str:
    return " AND ".join(
        f"s.{_quote_ident(col)} IS NOT DISTINCT FROM t.{_quote_ident(col)}"
        for col in key_columns
    )


def _describe_view(con: duckdb.DuckDBPyConnection, view_name: str) -> dict[str, str]:
    return {str(row[0]): str(row[1]) for row in con.execute(f"DESCRIBE {view_name}").fetchall()}


def _check_schema(con: duckdb.DuckDBPyConnection) -> SchemaParity:
    source_cols = _describe_view(con, "src")
    target_cols = _describe_view(con, "tgt")
    missing = [c for c in source_cols if c not in target_cols]
    extra = [c for c in target_cols if c not in source_cols]
    shared = [c for c in source_cols if c in target_cols]
    type_mismatches = [
        TypeMismatch(column=c, source_type=source_cols[c], target_type=target_cols[c])
        for c in shared
        if source_cols[c] != target_cols[c]
    ]
    return SchemaParity(
        source_columns=source_cols,
        target_columns=target_cols,
        missing_columns=missing,
        extra_columns=extra,
        type_mismatches=type_mismatches,
        shared_columns=shared,
        is_match=not (missing or extra or type_mismatches),
    )


def _check_row_counts(
    con: duckdb.DuckDBPyConnection, key_columns: list[str], join_cond: str
) -> RowCountParity:
    source_count = int(con.execute("SELECT COUNT(*) FROM src").fetchone()[0])
    target_count = int(con.execute("SELECT COUNT(*) FROM tgt").fetchone()[0])
    only_src_count = int(
        con.execute(f"SELECT COUNT(*) FROM src s ANTI JOIN tgt t ON {join_cond}").fetchone()[0]
    )
    only_tgt_count = int(
        con.execute(f"SELECT COUNT(*) FROM tgt t ANTI JOIN src s ON {join_cond}").fetchone()[0]
    )

    src_keys = ", ".join(f"s.{_quote_ident(k)}" for k in key_columns)
    tgt_keys = ", ".join(f"t.{_quote_ident(k)}" for k in key_columns)
    src_order = ", ".join(f"s.{_quote_ident(k)} NULLS LAST" for k in key_columns)
    tgt_order = ", ".join(f"t.{_quote_ident(k)} NULLS LAST" for k in key_columns)

    only_src_samples = [
        dict(zip(key_columns, row))
        for row in con.execute(
            f"SELECT {src_keys} FROM src s ANTI JOIN tgt t ON {join_cond} "
            f"ORDER BY {src_order} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
    ]
    only_tgt_samples = [
        dict(zip(key_columns, row))
        for row in con.execute(
            f"SELECT {tgt_keys} FROM tgt t ANTI JOIN src s ON {join_cond} "
            f"ORDER BY {tgt_order} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
    ]

    return RowCountParity(
        source_count=source_count,
        target_count=target_count,
        only_in_source_count=only_src_count,
        only_in_target_count=only_tgt_count,
        only_in_source_samples=only_src_samples,
        only_in_target_samples=only_tgt_samples,
        is_match=(source_count == target_count and only_src_count == 0 and only_tgt_count == 0),
    )


def _column_predicates(
    col: str, src_type: str, tgt_type: str, float_tolerance: float
) -> tuple[bool, str, str, str]:
    sc, tc = f"s.{_quote_ident(col)}", f"t.{_quote_ident(col)}"
    null_expr = f"(({sc} IS NULL) != ({tc} IS NULL))"
    use_float = (
        (_is_float_type(src_type) or _is_float_type(tgt_type))
        and _is_numeric_type(src_type)
        and _is_numeric_type(tgt_type)
    )
    if use_float:
        tol_literal = repr(float(float_tolerance))
        val_expr = (
            f"({sc} IS NOT NULL AND {tc} IS NOT NULL AND "
            f"(ABS({sc} - {tc}) > {tol_literal} OR "
            f"ISNAN(CAST({sc} AS DOUBLE)) != ISNAN(CAST({tc} AS DOUBLE))))"
        )
    else:
        val_expr = f"({sc} IS NOT NULL AND {tc} IS NOT NULL AND {sc} IS DISTINCT FROM {tc})"
    return use_float, null_expr, val_expr, f"({null_expr} OR {val_expr})"


def _check_values(
    con: duckdb.DuckDBPyConnection,
    schema: SchemaParity,
    key_columns: list[str],
    join_cond: str,
    float_tolerance: float,
) -> ValueParity:
    key_set = set(key_columns)
    compared_columns = [c for c in schema.shared_columns if c not in key_set]
    column_mismatches: dict[str, ColumnValueMismatch] = {}
    row_predicates: list[str] = []

    src_keys_select = ", ".join(f"s.{_quote_ident(k)}" for k in key_columns)
    src_order = ", ".join(f"s.{_quote_ident(k)} NULLS LAST" for k in key_columns)

    for col in compared_columns:
        src_type, tgt_type = schema.source_columns[col], schema.target_columns[col]
        use_float, null_expr, val_expr, any_expr = _column_predicates(
            col, src_type, tgt_type, float_tolerance
        )
        sc, tc = f"s.{_quote_ident(col)}", f"t.{_quote_ident(col)}"
        dtype_label = src_type if src_type == tgt_type else f"{src_type} vs {tgt_type}"

        try:
            counts = con.execute(
                f"SELECT COUNT(*) FILTER (WHERE {any_expr}), "
                f"COUNT(*) FILTER (WHERE {null_expr}), COUNT(*) FILTER (WHERE {val_expr}) "
                f"FROM src s INNER JOIN tgt t ON {join_cond}"
            ).fetchone()
            mismatch_count, null_count, val_count = int(counts[0]), int(counts[1]), int(counts[2])
        except duckdb.Error as exc:
            column_mismatches[col] = ColumnValueMismatch(
                column=col,
                data_type=dtype_label,
                is_float_comparison=use_float,
                mismatch_count=0,
                error=f"{type(exc).__name__}: {exc}",
            )
            continue

        row_predicates.append(any_expr)
        if mismatch_count == 0:
            continue

        val_label = "float_tolerance_exceeded" if use_float else "value_mismatch"
        sample_rows = con.execute(
            f"SELECT {src_keys_select}, {sc}, {tc}, "
            f"CASE WHEN {null_expr} THEN 'null_mismatch' ELSE '{val_label}' END "
            f"FROM src s INNER JOIN tgt t ON {join_cond} "
            f"WHERE {any_expr} ORDER BY {src_order} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
        n_keys = len(key_columns)
        samples = [
            {
                "keys": dict(zip(key_columns, row[:n_keys])),
                "source_value": row[n_keys],
                "target_value": row[n_keys + 1],
                "category": row[n_keys + 2],
            }
            for row in sample_rows
        ]
        column_mismatches[col] = ColumnValueMismatch(
            column=col,
            data_type=dtype_label,
            is_float_comparison=use_float,
            mismatch_count=mismatch_count,
            null_mismatch_count=null_count,
            value_mismatch_count=val_count,
            samples=samples,
        )

    total_mismatched_rows = 0
    if row_predicates and any(m.mismatch_count > 0 for m in column_mismatches.values()):
        combined = " OR ".join(row_predicates)
        total_mismatched_rows = int(
            con.execute(
                f"SELECT COUNT(*) FROM src s INNER JOIN tgt t ON {join_cond} WHERE {combined}"
            ).fetchone()[0]
        )

    return ValueParity(
        compared_columns=compared_columns,
        total_mismatched_rows=total_mismatched_rows,
        column_mismatches=column_mismatches,
        is_match=len(column_mismatches) == 0,
    )


def run_parity_check(
    source_path: str,
    target_path: str,
    key_columns: list[str],
    float_tolerance: float = 1e-6,
) -> ParityReport:
    """Compare two Parquet datasets using deterministic DuckDB SQL."""
    schema: SchemaParity | None = None
    row_counts: RowCountParity | None = None
    values: ValueParity | None = None

    def _err(error: str, error_type: str) -> ParityReport:
        return ParityReport(
            source_path=source_path, target_path=target_path,
            key_columns=key_columns, float_tolerance=float_tolerance,
            is_parity=False, schema=schema, row_counts=row_counts,
            values=values, error=error, error_type=error_type,
        )

    if not key_columns or any(not k.strip() for k in key_columns):
        return _err("key_columns must contain at least one non-empty column name.", "ValueError")
    if math.isnan(float_tolerance) or float_tolerance < 0:
        return _err("float_tolerance must be a non-negative finite number.", "ValueError")

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con = duckdb.connect(database=":memory:")
        con.execute(f"CREATE OR REPLACE TEMP VIEW src AS SELECT * FROM read_parquet({_quote_literal(source_path)})")
        con.execute(f"CREATE OR REPLACE TEMP VIEW tgt AS SELECT * FROM read_parquet({_quote_literal(target_path)})")

        schema = _check_schema(con)
        missing_keys = [k for k in key_columns if k not in schema.source_columns or k not in schema.target_columns]
        if missing_keys:
            return _err(f"Key column(s) missing from source or target: {', '.join(missing_keys)}", "KeyError")

        join_cond = _build_key_join_condition(key_columns)
        row_counts = _check_row_counts(con, key_columns, join_cond)
        values = _check_values(con, schema, key_columns, join_cond, float_tolerance)

        return ParityReport(
            source_path=source_path, target_path=target_path,
            key_columns=key_columns, float_tolerance=float_tolerance,
            is_parity=schema.is_match and row_counts.is_match and values.is_match,
            schema=schema, row_counts=row_counts, values=values,
        )
    except Exception as exc:
        return _err(str(exc), type(exc).__name__)
    finally:
        if con is not None:
            con.close()
