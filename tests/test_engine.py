"""Tests for the DuckDB parity engine and CLI using synthetic Parquet fixtures."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest
from typer.testing import CliRunner

from parity_cli.cli import app
from parity_cli.engine import run_parity_check


def _write_parquet(path: Path, query: str) -> str:
    """Materialize a DuckDB SQL query directly to a Parquet file."""
    con = duckdb.connect(database=":memory:")
    try:
        escaped = str(path).replace("'", "''")
        con.execute(f"COPY ({query}) TO '{escaped}' (FORMAT PARQUET)")
    finally:
        con.close()
    return str(path)


@pytest.fixture()
def make_parquet(tmp_path: Path):
    """Factory fixture that writes DuckDB-generated Parquet files under tmp_path."""

    def _make(filename: str, query: str) -> str:
        return _write_parquet(tmp_path / filename, query)

    return _make


def test_exact_match_pass(make_parquet) -> None:
    query = """
        SELECT * FROM (VALUES
            (1, 'a', 10.5::DOUBLE, 'alpha'),
            (2, 'b', NULL::DOUBLE, 'beta'),
            (3, 'c', 30.25::DOUBLE, NULL::VARCHAR)
        ) AS t(id, sub_id, score, label)
    """
    src = make_parquet("src_exact.parquet", query)
    tgt = make_parquet("tgt_exact.parquet", query)

    report = run_parity_check(src, tgt, key_columns=["id", "sub_id"])

    assert report.error is None
    assert report.is_parity is True
    assert report.schema is not None and report.schema.is_match is True
    assert report.row_counts is not None
    assert report.row_counts.is_match is True
    assert report.row_counts.source_count == 3
    assert report.row_counts.target_count == 3
    assert report.values is not None
    assert report.values.is_match is True
    assert report.values.column_mismatches == {}

    parsed = json.loads(report.to_json())
    assert parsed["is_parity"] is True


def test_schema_type_and_column_mismatch(make_parquet) -> None:
    src = make_parquet(
        "src_schema.parquet",
        "SELECT 1::INTEGER AS id, 10::INTEGER AS amount, 'x'::VARCHAR AS only_src",
    )
    tgt = make_parquet(
        "tgt_schema.parquet",
        "SELECT 1::INTEGER AS id, 10::BIGINT AS amount, 'y'::VARCHAR AS only_tgt",
    )

    report = run_parity_check(src, tgt, key_columns=["id"])

    assert report.error is None
    assert report.is_parity is False
    assert report.schema is not None
    assert report.schema.is_match is False
    assert report.schema.missing_columns == ["only_src"]
    assert report.schema.extra_columns == ["only_tgt"]
    assert len(report.schema.type_mismatches) == 1
    tm = report.schema.type_mismatches[0]
    assert tm.column == "amount"
    assert tm.source_type == "INTEGER"
    assert tm.target_type == "BIGINT"


def test_missing_and_extra_rows_with_sample_cap(make_parquet) -> None:
    src = make_parquet(
        "src_rows.parquet",
        "SELECT i AS id, 'ok' AS val FROM range(1, 10) t(i)",  # 1..9
    )
    tgt = make_parquet(
        "tgt_rows.parquet",
        "SELECT i AS id, 'ok' AS val FROM range(8, 16) t(i)",  # 8..15
    )

    report = run_parity_check(src, tgt, key_columns=["id"])

    assert report.error is None
    assert report.is_parity is False
    assert report.row_counts is not None
    rc = report.row_counts
    assert rc.is_match is False
    assert rc.source_count == 9
    assert rc.target_count == 8
    assert rc.only_in_source_count == 7  # 1..7
    assert rc.only_in_target_count == 6  # 10..15
    assert len(rc.only_in_source_samples) == 5
    assert len(rc.only_in_target_samples) == 5
    assert rc.only_in_source_samples == [{"id": i} for i in range(1, 6)]
    assert rc.only_in_target_samples == [{"id": i} for i in range(10, 15)]


def test_null_vs_non_null_mismatch(make_parquet) -> None:
    src = make_parquet(
        "src_null.parquet",
        """
        SELECT * FROM (VALUES
            (1, NULL::VARCHAR, NULL::DOUBLE),
            (2, 'present', 1.0::DOUBLE),
            (3, NULL::VARCHAR, 2.0::DOUBLE)
        ) AS t(id, name, val)
        """,
    )
    tgt = make_parquet(
        "tgt_null.parquet",
        """
        SELECT * FROM (VALUES
            (1, NULL::VARCHAR, NULL::DOUBLE),
            (2, NULL::VARCHAR, 1.0::DOUBLE),
            (3, 'present', NULL::DOUBLE)
        ) AS t(id, name, val)
        """,
    )

    report = run_parity_check(src, tgt, key_columns=["id"])

    assert report.error is None
    assert report.is_parity is False
    assert report.values is not None
    assert report.values.is_match is False
    assert report.values.total_mismatched_rows == 2

    name_mm = report.values.column_mismatches["name"]
    assert name_mm.mismatch_count == 2
    assert name_mm.null_mismatch_count == 2
    assert name_mm.value_mismatch_count == 0
    assert {s["keys"]["id"] for s in name_mm.samples} == {2, 3}
    assert all(s["category"] == "null_mismatch" for s in name_mm.samples)

    val_mm = report.values.column_mismatches["val"]
    assert val_mm.mismatch_count == 1
    assert val_mm.null_mismatch_count == 1
    assert val_mm.samples[0]["keys"] == {"id": 3}


def test_float_tolerance_within_and_outside(make_parquet) -> None:
    src = make_parquet(
        "src_float.parquet",
        """
        SELECT * FROM (VALUES
            (1, 1.0000000::DOUBLE, 10.000000::DECIMAL(12,6)),
            (2, 2.5000000::DOUBLE, 20.000000::DECIMAL(12,6))
        ) AS t(id, metric, dec_metric)
        """,
    )
    tgt_within = make_parquet(
        "tgt_within.parquet",
        """
        SELECT * FROM (VALUES
            (1, 1.0000005::DOUBLE, 10.000000::DECIMAL(12,6)),
            (2, 2.5000009::DOUBLE, 20.000001::DECIMAL(12,6))
        ) AS t(id, metric, dec_metric)
        """,
    )
    tgt_outside = make_parquet(
        "tgt_outside.parquet",
        """
        SELECT * FROM (VALUES
            (1, 1.0000005::DOUBLE, 10.000000::DECIMAL(12,6)),
            (2, 2.5005000::DOUBLE, 20.010000::DECIMAL(12,6))
        ) AS t(id, metric, dec_metric)
        """,
    )

    pass_report = run_parity_check(src, tgt_within, key_columns=["id"], float_tolerance=1e-6)
    assert pass_report.is_parity is True
    assert pass_report.values is not None and pass_report.values.is_match is True

    fail_report = run_parity_check(src, tgt_outside, key_columns=["id"], float_tolerance=1e-6)
    assert fail_report.is_parity is False
    assert fail_report.values is not None
    assert fail_report.values.is_match is False
    assert fail_report.values.column_mismatches["metric"].mismatch_count == 1
    assert fail_report.values.column_mismatches["metric"].samples[0]["category"] == "float_tolerance_exceeded"
    assert fail_report.values.column_mismatches["dec_metric"].mismatch_count == 1


def test_structured_error_on_missing_file_and_missing_key(make_parquet, tmp_path: Path) -> None:
    src = make_parquet("src_err.parquet", "SELECT 1 AS id, 'x' AS v")
    tgt = make_parquet("tgt_err.parquet", "SELECT 1 AS id, 'x' AS v")

    missing_key_report = run_parity_check(src, tgt, key_columns=["nonexistent_key"])
    assert missing_key_report.is_parity is False
    assert missing_key_report.error is not None
    assert missing_key_report.error_type == "KeyError"
    assert missing_key_report.schema is not None

    missing_file_report = run_parity_check(
        str(tmp_path / "does_not_exist.parquet"),
        tgt,
        key_columns=["id"],
    )
    assert missing_file_report.is_parity is False
    assert missing_file_report.error is not None
    assert missing_file_report.error_type is not None


def test_cli_diff_exit_codes_and_json_out(make_parquet, tmp_path: Path) -> None:
    runner = CliRunner()
    src = make_parquet("cli_src.parquet", "SELECT 1 AS id, 1.0::DOUBLE AS val")
    tgt_ok = make_parquet("cli_tgt_ok.parquet", "SELECT 1 AS id, 1.0000001::DOUBLE AS val")
    tgt_bad = make_parquet("cli_tgt_bad.parquet", "SELECT 1 AS id, 2.0::DOUBLE AS val")

    json_pass = tmp_path / "pass.json"
    res_pass = runner.invoke(
        app,
        ["diff", src, tgt_ok, "--keys", "id", "--tol", "1e-6", "--json-out", str(json_pass)],
    )
    assert res_pass.exit_code == 0, res_pass.output
    assert json.loads(json_pass.read_text(encoding="utf-8"))["is_parity"] is True

    json_fail = tmp_path / "fail.json"
    res_fail = runner.invoke(
        app,
        ["diff", src, tgt_bad, "--keys", "id", "--tol", "1e-6", "--json-out", str(json_fail)],
    )
    assert res_fail.exit_code == 1
    assert "id=1: 1.0 -> 2.0" in res_fail.output
    assert "(float_tolerance_exceeded)" in res_fail.output
    fail_payload = json.loads(json_fail.read_text(encoding="utf-8"))
    assert fail_payload["is_parity"] is False
    assert fail_payload["values"]["column_mismatches"]["val"]["mismatch_count"] == 1


def test_nan_and_inf_float_comparisons(make_parquet) -> None:
    src_match = make_parquet(
        "src_nan_inf_ok.parquet",
        """
        SELECT * FROM (VALUES
            (1, 'nan'::DOUBLE),
            (2, 'inf'::DOUBLE),
            (3, '-inf'::DOUBLE)
        ) AS t(id, v)
        """,
    )
    tgt_match = make_parquet(
        "tgt_nan_inf_ok.parquet",
        """
        SELECT * FROM (VALUES
            (1, 'nan'::DOUBLE),
            (2, 'inf'::DOUBLE),
            (3, '-inf'::DOUBLE)
        ) AS t(id, v)
        """,
    )
    ok_report = run_parity_check(src_match, tgt_match, key_columns=["id"])
    assert ok_report.is_parity is True
    assert ok_report.values is not None and ok_report.values.is_match is True

    src_diff = make_parquet(
        "src_nan_inf_diff.parquet",
        """
        SELECT * FROM (VALUES
            (1, 'nan'::DOUBLE),
            (2, 'inf'::DOUBLE),
            (3, 'nan'::DOUBLE),
            (4, 'inf'::DOUBLE)
        ) AS t(id, v)
        """,
    )
    tgt_diff = make_parquet(
        "tgt_nan_inf_diff.parquet",
        """
        SELECT * FROM (VALUES
            (1, 1.0::DOUBLE),
            (2, '-inf'::DOUBLE),
            (3, 'inf'::DOUBLE),
            (4, 1.0::DOUBLE)
        ) AS t(id, v)
        """,
    )
    diff_report = run_parity_check(src_diff, tgt_diff, key_columns=["id"])
    assert diff_report.is_parity is False
    assert diff_report.values is not None
    mm = diff_report.values.column_mismatches["v"]
    assert mm.mismatch_count == 4
    assert mm.value_mismatch_count == 4
    assert [s["keys"]["id"] for s in mm.samples] == [1, 2, 3, 4]


def test_duplicate_primary_keys(make_parquet) -> None:
    src = make_parquet(
        "src_dup.parquet",
        "SELECT (i % 7) AS id, i AS v FROM range(14) t(i)",
    )
    tgt = make_parquet(
        "tgt_dup.parquet",
        "SELECT 1 AS id, 10 AS v UNION ALL SELECT 1 AS id, 20 AS v",
    )

    report = run_parity_check(src, tgt, key_columns=["id"])
    assert report.is_parity is False
    assert report.error_type == "DuplicateKeyError"
    assert report.error is not None
    assert report.values is None
    assert report.row_counts is not None
    assert report.row_counts.is_match is False
    assert report.row_counts.source_duplicate_keys == 7
    assert report.row_counts.target_duplicate_keys == 1
    assert len(report.row_counts.source_duplicate_key_samples) == 5
    assert report.row_counts.target_duplicate_key_samples == [{"id": 1}]


def test_non_finite_tolerance_rejected(make_parquet) -> None:
    src = make_parquet("src_tol.parquet", "SELECT 1 AS id, 1.0 AS v")
    tgt = make_parquet("tgt_tol.parquet", "SELECT 1 AS id, 1.0 AS v")

    for bad_tol in (float("inf"), float("-inf"), float("nan"), -0.1):
        report = run_parity_check(src, tgt, key_columns=["id"], float_tolerance=bad_tol)
        assert report.is_parity is False
        assert report.error_type == "ValueError"


def test_incompatible_column_fallback(make_parquet) -> None:
    src = make_parquet("src_incompat.parquet", "SELECT 1 AS id, 10 AS ok_col, 5::INTEGER AS bad_col")
    tgt = make_parquet("tgt_incompat.parquet", "SELECT 1 AS id, 20 AS ok_col, 'abc'::VARCHAR AS bad_col")

    report = run_parity_check(src, tgt, key_columns=["id"])
    assert report.is_parity is False
    assert report.values is not None
    assert report.values.is_match is False
    assert report.values.column_mismatches["ok_col"].mismatch_count == 1
    assert report.values.column_mismatches["bad_col"].error is not None


def test_cli_schema_details_and_markup_escape(make_parquet) -> None:
    runner = CliRunner()
    src = make_parquet(
        "cli_schema_src.parquet",
        "SELECT 1 AS id, 10::INTEGER AS num, '[red]a[/red]'::VARCHAR AS txt, 1 AS only_src",
    )
    tgt = make_parquet(
        "cli_schema_tgt.parquet",
        "SELECT 1 AS id, 10::BIGINT AS num, '[bold]b[/bold]'::VARCHAR AS txt, 2 AS only_tgt",
    )

    res = runner.invoke(app, ["diff", src, tgt, "--keys", "id"])
    assert res.exit_code == 1
    normalized = " ".join(res.output.split())
    assert "only_src" in normalized
    assert "only_tgt" in normalized
    assert "INTEGER" in normalized and "BIGINT" in normalized
    assert "[red]a[/red]" in normalized
    assert "[bold]b[/bold]" in normalized
