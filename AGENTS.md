# Project Rules: duckdb-parity

## Environment & Tooling
- Always use the local virtual environment at `.venv/bin/python` and `.venv/bin/pytest`. Never install packages globally.
- Keep dependencies minimal: stick to `duckdb`, `sqlglot`, `typer`, `rich`, and `pytest`. Do not add `pandas`, `polars`, or heavy wrappers unless explicitly requested.

## Architecture & Coding Standards
- Keep the parity engine (`src/parity_cli/engine.py`) 100% deterministic DuckDB SQL—no LLM calls inside the diff engine.
- Keep modules small and focused (under ~250 lines per file) with clean type hints.
- Use DuckDB's `IS DISTINCT FROM` for NULL-safe comparisons and explicit floating-point tolerance checks (`ABS(a - b) > tol`).
- Never silently swallow exceptions; return structured error fields in the report model.

## Testing & Verification
- After any code change, run `.venv/bin/pytest -q` and fix all failures before finishing.
- All tests must generate synthetic Parquet fixtures dynamically using DuckDB in `tmp_path`—never commit binary test data files.
