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

_FLOAT_TYPES = frozenset({"FLOAT", "REAL", "FLOAT4", "DOUBLE", "FLOAT8", "DECIMAL", "NUMERIC"})
_INT_TYPES = frozenset(
    {
        "TINYINT", "SMALLINT", "INTEGER", "INT", "INT1", "INT2", "INT4",
        "BIGINT", "INT8", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
    }
)
_SAMPLE_LIMIT = 5


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _base_type(dtype: str) -> str:
    return dtype.split("(", 1)[0].strip().upper()


def _is_float(dtype: str) -> bool:
    return _base_type(dtype) in _FLOAT_TYPES


def _is_numeric(dtype: str) -> bool:
    base = _base_type(dtype)
    return base in _FLOAT_TYPES or base in _INT_TYPES


def _describe_view(con: duckdb.DuckDBPyConnection, view_name: str) -> dict[str, str]:
    return {str(r[0]): str(r[1]) for r in con.execute(f"DESCRIBE {view_name}").fetchall()}


def _check_schema(con: duckdb.DuckDBPyConnection) -> SchemaParity:
    src_cols, tgt_cols = _describe_view(con, "src"), _describe_view(con, "tgt")
    missing = [c for c in src_cols if c not in tgt_cols]
    extra = [c for c in tgt_cols if c not in src_cols]
    shared = [c for c in src_cols if c in tgt_cols]
    mismatches = [
        TypeMismatch(column=c, source_type=src_cols[c], target_type=tgt_cols[c])
        for c in shared
        if src_cols[c] != tgt_cols[c]
    ]
    return SchemaParity(
        source_columns=src_cols, target_columns=tgt_cols,
        missing_columns=missing, extra_columns=extra,
        type_mismatches=mismatches, shared_columns=shared,
        is_match=not (missing or extra or mismatches),
    )


def _check_duplicate_keys(
    con: duckdb.DuckDBPyConnection, view_name: str, key_columns: list[str]
) -> tuple[int, list[dict[str, object]]]:
    keys_sql = ", ".join(_qi(k) for k in key_columns)
    order_sql = ", ".join(f"{_qi(k)} NULLS LAST" for k in key_columns)
    dup_sql = f"SELECT {keys_sql} FROM {view_name} GROUP BY {keys_sql} HAVING COUNT(*) > 1"
    dup_count = int(con.execute(f"SELECT COUNT(*) FROM ({dup_sql})").fetchone()[0])
    if dup_count == 0:
        return 0, []
    rows = con.execute(f"{dup_sql} ORDER BY {order_sql} LIMIT {_SAMPLE_LIMIT}").fetchall()
    return dup_count, [dict(zip(key_columns, row)) for row in rows]


def _check_row_counts(
    con: duckdb.DuckDBPyConnection, key_columns: list[str], join_cond: str
) -> RowCountParity:
    src_count = int(con.execute("SELECT COUNT(*) FROM src").fetchone()[0])
    tgt_count = int(con.execute("SELECT COUNT(*) FROM tgt").fetchone()[0])
    only_src = int(con.execute(f"SELECT COUNT(*) FROM src s ANTI JOIN tgt t ON {join_cond}").fetchone()[0])
    only_tgt = int(con.execute(f"SELECT COUNT(*) FROM tgt t ANTI JOIN src s ON {join_cond}").fetchone()[0])

    s_keys = ", ".join(f"s.{_qi(k)}" for k in key_columns)
    t_keys = ", ".join(f"t.{_qi(k)}" for k in key_columns)
    s_ord = ", ".join(f"s.{_qi(k)} NULLS LAST" for k in key_columns)
    t_ord = ", ".join(f"t.{_qi(k)} NULLS LAST" for k in key_columns)

    only_src_samples = [
        dict(zip(key_columns, r))
        for r in con.execute(
            f"SELECT {s_keys} FROM src s ANTI JOIN tgt t ON {join_cond} ORDER BY {s_ord} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
    ]
    only_tgt_samples = [
        dict(zip(key_columns, r))
        for r in con.execute(
            f"SELECT {t_keys} FROM tgt t ANTI JOIN src s ON {join_cond} ORDER BY {t_ord} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
    ]
    src_dups, src_dup_samples = _check_duplicate_keys(con, "src", key_columns)
    tgt_dups, tgt_dup_samples = _check_duplicate_keys(con, "tgt", key_columns)

    is_match = (
        src_count == tgt_count
        and only_src == 0
        and only_tgt == 0
        and src_dups == 0
        and tgt_dups == 0
    )
    return RowCountParity(
        source_count=src_count, target_count=tgt_count,
        only_in_source_count=only_src, only_in_target_count=only_tgt,
        only_in_source_samples=only_src_samples, only_in_target_samples=only_tgt_samples,
        source_duplicate_keys=src_dups, target_duplicate_keys=tgt_dups,
        source_duplicate_key_samples=src_dup_samples, target_duplicate_key_samples=tgt_dup_samples,
        is_match=is_match,
    )


def _column_predicates(
    col: str, src_type: str, tgt_type: str, float_tolerance: float
) -> tuple[bool, str, str, str]:
    sc, tc = f"s.{_qi(col)}", f"t.{_qi(col)}"
    null_expr = f"(({sc} IS NULL) != ({tc} IS NULL))"
    use_float = (
        (_is_float(src_type) or _is_float(tgt_type))
        and _is_numeric(src_type)
        and _is_numeric(tgt_type)
    )
    if use_float:
        tol = repr(float(float_tolerance))
        val_expr = (
            f"({sc} IS NOT NULL AND {tc} IS NOT NULL AND "
            f"(CASE WHEN ISFINITE(CAST({sc} AS DOUBLE)) AND ISFINITE(CAST({tc} AS DOUBLE)) "
            f"THEN ABS({sc} - {tc}) > {tol} ELSE {sc} IS DISTINCT FROM {tc} END))"
        )
    else:
        val_expr = f"({sc} IS NOT NULL AND {tc} IS NOT NULL AND {sc} IS DISTINCT FROM {tc})"
    return use_float, null_expr, val_expr, f"({null_expr} OR {val_expr})"


def _aggregate_counts(
    con: duckdb.DuckDBPyConnection,
    specs: list[tuple[str, str, str, bool, str, str, str]],
    join_cond: str,
) -> tuple[dict[str, tuple[int, int, int]], dict[str, str], int]:
    """Compute per-column mismatch counts in one pass, falling back per column on type errors."""
    counts_by_col: dict[str, tuple[int, int, int]] = {}
    errors_by_col: dict[str, str] = {}
    aggs = ", ".join(
        f"COUNT(*) FILTER (WHERE {any_e}), COUNT(*) FILTER (WHERE {null_e}), COUNT(*) FILTER (WHERE {val_e})"
        for _, _, _, _, null_e, val_e, any_e in specs
    )
    combined = " OR ".join(any_e for *_, any_e in specs)
    try:
        row = con.execute(
            f"SELECT {aggs}, COUNT(*) FILTER (WHERE {combined}) FROM src s INNER JOIN tgt t ON {join_cond}"
        ).fetchone()
        for idx, (col, *_) in enumerate(specs):
            base = idx * 3
            counts_by_col[col] = (int(row[base]), int(row[base + 1]), int(row[base + 2]))
        return counts_by_col, errors_by_col, int(row[-1])
    except duckdb.Error:
        ok_exprs: list[str] = []
        for col, _, _, _, null_e, val_e, any_e in specs:
            try:
                r = con.execute(
                    f"SELECT COUNT(*) FILTER (WHERE {any_e}), "
                    f"COUNT(*) FILTER (WHERE {null_e}), COUNT(*) FILTER (WHERE {val_e}) "
                    f"FROM src s INNER JOIN tgt t ON {join_cond}"
                ).fetchone()
                counts_by_col[col] = (int(r[0]), int(r[1]), int(r[2]))
                ok_exprs.append(any_e)
            except duckdb.Error as exc:
                errors_by_col[col] = f"{type(exc).__name__}: {exc}"
        total_rows = 0
        if ok_exprs and any(c[0] > 0 for c in counts_by_col.values()):
            total_rows = int(
                con.execute(
                    f"SELECT COUNT(*) FROM src s INNER JOIN tgt t ON {join_cond} "
                    f"WHERE {' OR '.join(ok_exprs)}"
                ).fetchone()[0]
            )
        return counts_by_col, errors_by_col, total_rows


def _check_values(
    con: duckdb.DuckDBPyConnection,
    schema: SchemaParity,
    key_columns: list[str],
    join_cond: str,
    float_tolerance: float,
) -> ValueParity:
    key_set = set(key_columns)
    compared_columns = [c for c in schema.shared_columns if c not in key_set]
    if not compared_columns:
        return ValueParity(compared_columns=[], total_mismatched_rows=0, column_mismatches={}, is_match=True)

    specs = [
        (c, schema.source_columns[c], schema.target_columns[c],
         *_column_predicates(c, schema.source_columns[c], schema.target_columns[c], float_tolerance))
        for c in compared_columns
    ]
    counts_by_col, errors_by_col, total_mismatched_rows = _aggregate_counts(con, specs, join_cond)

    column_mismatches: dict[str, ColumnValueMismatch] = {}
    s_keys = ", ".join(f"s.{_qi(k)}" for k in key_columns)
    s_ord = ", ".join(f"s.{_qi(k)} NULLS LAST" for k in key_columns)
    n_keys = len(key_columns)

    for col, src_t, tgt_t, use_float, null_e, _, any_e in specs:
        dtype_label = src_t if src_t == tgt_t else f"{src_t} vs {tgt_t}"
        if col in errors_by_col:
            column_mismatches[col] = ColumnValueMismatch(
                column=col, data_type=dtype_label, is_float_comparison=use_float,
                mismatch_count=0, error=errors_by_col[col],
            )
            continue
        mm_count, null_count, val_count = counts_by_col[col]
        if mm_count == 0:
            continue

        val_label = "float_tolerance_exceeded" if use_float else "value_mismatch"
        sc, tc = f"s.{_qi(col)}", f"t.{_qi(col)}"
        sample_rows = con.execute(
            f"SELECT {s_keys}, {sc}, {tc}, "
            f"CASE WHEN {null_e} THEN 'null_mismatch' ELSE '{val_label}' END "
            f"FROM src s INNER JOIN tgt t ON {join_cond} "
            f"WHERE {any_e} ORDER BY {s_ord} LIMIT {_SAMPLE_LIMIT}"
        ).fetchall()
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
            column=col, data_type=dtype_label, is_float_comparison=use_float,
            mismatch_count=mm_count, null_mismatch_count=null_count,
            value_mismatch_count=val_count, samples=samples,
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
    if not math.isfinite(float_tolerance) or float_tolerance < 0:
        return _err("float_tolerance must be a non-negative finite number.", "ValueError")

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con = duckdb.connect(database=":memory:")
        con.execute(f"CREATE OR REPLACE TEMP VIEW src AS SELECT * FROM read_parquet({_ql(source_path)})")
        con.execute(f"CREATE OR REPLACE TEMP VIEW tgt AS SELECT * FROM read_parquet({_ql(target_path)})")

        schema = _check_schema(con)
        missing_keys = [k for k in key_columns if k not in schema.source_columns or k not in schema.target_columns]
        if missing_keys:
            return _err(f"Key column(s) missing from source or target: {', '.join(missing_keys)}", "KeyError")

        join_cond = " AND ".join(f"s.{_qi(c)} IS NOT DISTINCT FROM t.{_qi(c)}" for c in key_columns)
        row_counts = _check_row_counts(con, key_columns, join_cond)
        if row_counts.source_duplicate_keys > 0 or row_counts.target_duplicate_keys > 0:
            return _err(
                f"Duplicate primary key(s) detected (source={row_counts.source_duplicate_keys}, "
                f"target={row_counts.target_duplicate_keys}); value comparison skipped to prevent Cartesian join.",
                "DuplicateKeyError",
            )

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
