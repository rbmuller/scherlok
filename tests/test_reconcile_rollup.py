"""Tests for `scherlok reconcile --rollup` (#165): a target with one row per source key.

End-to-end against a real DuckDB file. `raw.line_items` has three lines per
order, and `mart.orders` is its aggregate, one row per order.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from scherlok.cli import app
from scherlok.detector.anomaly_types import (
    DUPLICATE_KEYS,
    EXTRA_KEYS,
    MISSING_KEYS,
    ROW_COUNT_MISMATCH,
    SUM_MISMATCH,
)
from scherlok.reconcile import reconcile_tables, validate_reconcile_args

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None,
    reason="duckdb not installed",
)

runner = CliRunner(env={"NO_COLOR": "1"})

SOURCE = "raw.line_items"
TARGET = "mart.orders"
ORDERS = 100
LINES_PER_ORDER = 3
LINES = ORDERS * LINES_PER_ORDER
DAYS = 4
ORDERS_PER_DAY = ORDERS // DAYS
SECOND_DAY = "2026-12-11"
THIRD_DAY = "2026-12-12"
AGGREGATE = (
    f"CREATE TABLE {TARGET} AS SELECT order_id, any_value(order_day) AS order_day, "
    f"SUM(amount) AS amount FROM {SOURCE} GROUP BY order_id"
)


@pytest.fixture()
def warehouse(tmp_path, monkeypatch) -> Path:
    """`raw.line_items` (three lines per order) and its aggregate `mart.orders`."""
    path = tmp_path / "warehouse.duckdb"
    _execute(
        path,
        "CREATE SCHEMA raw",
        "CREATE SCHEMA mart",
        f"CREATE TABLE {SOURCE} AS SELECT "
        f"CAST(i // {LINES_PER_ORDER} AS INTEGER) AS order_id, "
        f"i % {LINES_PER_ORDER} AS line_no, "
        f"DATE '2026-12-10' + CAST(i // {LINES_PER_ORDER} // {ORDERS_PER_DAY} AS INTEGER) "
        "AS order_day, "
        f"CAST(i AS DECIMAL(12, 2)) AS amount FROM range({LINES}) t(i)",
        AGGREGATE,
    )
    monkeypatch.setenv("SCHERLOK_CONNECTION", f"duckdb:///{path}")
    return path


def _execute(path: Path, *statements: str) -> None:
    import duckdb

    conn = duckdb.connect(str(path))
    try:
        for sql in statements:
            conn.execute(sql)
    finally:
        conn.close()


def _reconcile(*args: str):
    return runner.invoke(
        app,
        ["reconcile", "--source", SOURCE, "--target", TARGET,
         "--key", "order_id", "--sum", "amount", *args],
    )


def _reconcile_json(*args: str):
    result = _reconcile("--output", "json", *args)
    return result, json.loads(result.stdout)


def _types(payload: dict) -> list[str]:
    return [anomaly["type"] for anomaly in payload["anomalies"]]


def _by_type(payload: dict) -> dict[str, dict]:
    return {anomaly["type"]: anomaly for anomaly in payload["anomalies"]}


# ----- a correct aggregate ---------------------------------------------------------

def test_without_rollup_a_correct_aggregate_fails_on_its_row_count(warehouse):
    result, payload = _reconcile_json()

    assert result.exit_code == 1
    assert payload["rollup"] is False
    assert _types(payload) == [ROW_COUNT_MISMATCH]


def test_rollup_passes_on_a_correct_aggregate(warehouse):
    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 0, result.output
    assert payload["passed"] is True and payload["rollup"] is True
    assert payload["source"]["row_count"] == LINES
    assert payload["source"]["distinct_keys"] == payload["target"]["row_count"] == ORDERS
    # The source repeats every key by design, and that is not a finding.
    assert payload["source"]["duplicate_keys"] == ORDERS


def test_text_output_says_it_is_a_rollup(warehouse):
    result = _reconcile("--rollup")

    assert result.exit_code == 0, result.output
    assert "rollup: one target row per key" in result.output
    assert "one row per key; key order_id; totals of amount" in " ".join(result.output.split())


# ----- a wrong aggregate still fails -------------------------------------------------

def test_rollup_finds_a_dropped_key(warehouse):
    _execute(warehouse, f"DELETE FROM {TARGET} WHERE order_id = 7")

    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 1
    assert _types(payload) == [ROW_COUNT_MISMATCH, MISSING_KEYS, SUM_MISMATCH]
    count = _by_type(payload)[ROW_COUNT_MISMATCH]
    assert (count["baseline"], count["current"]) == (ORDERS, ORDERS - 1)
    assert f"distinct order_id values of {SOURCE}: 100 -> 99 (-1)" in count["message"]
    assert payload["missing_keys"] == 1


def test_rollup_finds_a_key_repeated_in_the_target(warehouse):
    _execute(warehouse, f"INSERT INTO {TARGET} SELECT * FROM {TARGET} WHERE order_id < 3")

    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 1
    assert _types(payload) == [ROW_COUNT_MISMATCH, DUPLICATE_KEYS, SUM_MISMATCH]
    duplicates = _by_type(payload)[DUPLICATE_KEYS]
    # The baseline is the none a rollup allows, not the source's repeated keys.
    assert (duplicates["baseline"], duplicates["current"]) == (0, 3)
    assert "a rollup has one row per key" in duplicates["message"]
    assert SOURCE not in duplicates["message"]


def test_rollup_finds_a_changed_total_with_every_key_in_place(warehouse):
    _execute(warehouse, f"UPDATE {TARGET} SET amount = amount * 2 WHERE order_id = 7")

    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 1
    assert _types(payload) == [SUM_MISMATCH]


def test_rollup_finds_a_key_the_source_lacks(warehouse):
    _execute(warehouse, f"INSERT INTO {TARGET} VALUES ({ORDERS + 1}, DATE '2026-12-13', 0)")

    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 1
    assert _types(payload) == [ROW_COUNT_MISMATCH, EXTRA_KEYS]
    assert payload["extra_keys"] == 1


def test_rows_with_a_null_key_stay_out_of_the_rollup_count(warehouse):
    """Lines without an order roll up to one NULL row, which has no key to match."""
    _execute(
        warehouse,
        f"UPDATE {SOURCE} SET order_id = NULL WHERE order_id = 7",
        f"DROP TABLE {TARGET}",
        AGGREGATE,
    )

    result, payload = _reconcile_json("--rollup")

    assert result.exit_code == 0, result.output
    assert payload["source"]["null_keys"] == LINES_PER_ORDER
    assert payload["target"]["null_keys"] == 1
    assert payload["target"]["row_count"] == ORDERS
    assert payload["source"]["distinct_keys"] == ORDERS - 1


# ----- with the other options --------------------------------------------------------

def test_rollup_on_a_composite_key(warehouse):
    _execute(
        warehouse,
        "CREATE TABLE mart.daily AS SELECT order_day, line_no, SUM(amount) AS amount "
        f"FROM {SOURCE} GROUP BY order_day, line_no",
    )

    result = runner.invoke(
        app,
        ["reconcile", "--source", SOURCE, "--target", "mart.daily", "--key", "order_day",
         "--key", "line_no", "--sum", "amount", "--rollup", "--output", "json"],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["target"]["row_count"] == DAYS * LINES_PER_ORDER


def test_rollup_with_a_window_compares_one_day(warehouse):
    _execute(warehouse, f"DELETE FROM {TARGET} WHERE order_day = DATE '{THIRD_DAY}'")
    window = ["--window-column", "order_day", "--since", SECOND_DAY, "--until", THIRD_DAY]

    whole, _ = _reconcile_json("--rollup")
    clean_day, payload = _reconcile_json("--rollup", *window)

    assert whole.exit_code == 1
    assert clean_day.exit_code == 0, clean_day.output
    assert payload["source"]["row_count"] == ORDERS_PER_DAY * LINES_PER_ORDER
    assert payload["target"]["row_count"] == ORDERS_PER_DAY
    assert payload["rollup"] is True and payload["window"]["since"] == SECOND_DAY


# ----- arguments -----------------------------------------------------------------------

def test_rollup_without_a_key_exits_1_before_connecting(monkeypatch):
    monkeypatch.delenv("SCHERLOK_CONNECTION", raising=False)

    result = runner.invoke(
        app, ["reconcile", "--source", SOURCE, "--target", TARGET, "--sum", "amount", "--rollup"]
    )

    assert result.exit_code == 1
    assert "A rollup needs a key" in result.output
    assert "No connection configured" not in result.output


def test_validate_reconcile_args_requires_a_key_for_a_rollup():
    assert validate_reconcile_args("a", "b", ["k"], None, 0.0, True) == (["k"], [])
    with pytest.raises(ValueError, match="A rollup needs a key"):
        validate_reconcile_args("a", "b", None, ["amount"], 0.0, True)


def test_reconcile_tables_takes_rollup(warehouse):
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector(f"duckdb:///{warehouse}")
    assert connector.connect() is True
    try:
        result = reconcile_tables(connector, SOURCE, TARGET, key_columns=["order_id"], rollup=True)
        with pytest.raises(ValueError, match="A rollup needs a key"):
            reconcile_tables(connector, SOURCE, TARGET, rollup=True)
    finally:
        connector.close()

    assert result.passed and result.rollup
