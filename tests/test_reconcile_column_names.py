"""Tests for `source=target` columns in `scherlok reconcile` (#165).

End-to-end against a real DuckDB file. `raw.charges` is a processor's report
and `mart.payments` the same rows under the warehouse's own column names,
with a date where the report has a timestamp.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from scherlok.cli import app
from scherlok.detector.anomaly_types import MISSING_KEYS, ROW_COUNT_MISMATCH, SUM_MISMATCH
from scherlok.reconcile import (
    ColumnPair,
    Window,
    split_columns,
    validate_reconcile_args,
    validate_window,
)

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None,
    reason="duckdb not installed",
)

runner = CliRunner(env={"NO_COLOR": "1"})

SOURCE = "raw.charges"
TARGET = "mart.payments"
ROWS = 96
ROWS_PER_DAY = 24
SECOND_DAY = "2026-12-11"
THIRD_DAY = "2026-12-12"
KEY = "charge_id=payment_id"
GROSS = "gross=amount"
FEES = "fees=fee"
WINDOW_COLUMN = "created_at=payment_date"
MAPPED = ["--key", KEY, "--sum", GROSS, "--sum", FEES]


@pytest.fixture()
def warehouse(tmp_path, monkeypatch) -> Path:
    """One charge per hour over four days, and the same rows renamed in the mart."""
    path = tmp_path / "warehouse.duckdb"
    _execute(
        path,
        "CREATE SCHEMA raw",
        "CREATE SCHEMA mart",
        f"CREATE TABLE {SOURCE} AS SELECT i AS charge_id, 'p' || (i % 3) AS processor, "
        "TIMESTAMP '2026-12-10 00:00:00' + to_hours(i) AS created_at, "
        "CAST(i AS DECIMAL(12, 2)) AS gross, CAST(i * 0.1 AS DECIMAL(12, 2)) AS fees "
        f"FROM range({ROWS}) t(i)",
        f"CREATE TABLE {TARGET} AS SELECT charge_id AS payment_id, processor, "
        f"CAST(created_at AS DATE) AS payment_date, gross AS amount, fees AS fee FROM {SOURCE}",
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
    return runner.invoke(app, ["reconcile", "--source", SOURCE, "--target", TARGET, *args])


def _reconcile_json(*args: str):
    result = _reconcile("--output", "json", *args)
    return result, json.loads(result.stdout)


def _by_type(payload: dict) -> dict[str, dict]:
    return {anomaly["type"]: anomaly for anomaly in payload["anomalies"]}


# ----- keys and totals -----------------------------------------------------------------

def test_the_same_name_on_both_sides_no_longer_works_here(warehouse):
    result = _reconcile("--key", "charge_id")

    assert result.exit_code == 1
    assert "Could not count" in result.output


def test_mapped_keys_and_totals_reconcile(warehouse):
    result, payload = _reconcile_json(*MAPPED)

    assert result.exit_code == 0, result.output
    assert payload["key"] == [KEY] and payload["sum"] == [GROSS, FEES]
    # Each side's totals are listed under the pair, so the two line up.
    assert payload["source"]["sums"] == payload["target"]["sums"]
    assert set(payload["source"]["sums"]) == {GROSS, FEES}
    assert payload["source"]["distinct_keys"] == payload["target"]["distinct_keys"] == ROWS


def test_a_lost_row_and_a_changed_total_name_the_pair(warehouse):
    _execute(
        warehouse,
        f"DELETE FROM {TARGET} WHERE payment_id = 7",
        f"UPDATE {TARGET} SET fee = fee + 1 WHERE payment_id = 8",
    )

    result, payload = _reconcile_json(*MAPPED)

    assert result.exit_code == 1
    findings = _by_type(payload)
    assert set(findings) == {ROW_COUNT_MISMATCH, MISSING_KEYS, SUM_MISMATCH}
    assert findings[MISSING_KEYS]["column"] == KEY
    assert f"{KEY} values in {SOURCE} are missing" in findings[MISSING_KEYS]["message"]
    totals = [a for a in payload["anomalies"] if a["type"] == SUM_MISMATCH]
    assert sorted(a["column"] for a in totals) == sorted([GROSS, FEES])
    assert payload["missing_keys"] == 1 and payload["extra_keys"] == 0


def test_a_key_only_in_the_target_is_extra(warehouse):
    _execute(
        warehouse, f"INSERT INTO {TARGET} VALUES (1000, 'p0', DATE '2026-12-10', 0, 0)"
    )

    _, payload = _reconcile_json("--key", KEY)

    assert payload["extra_keys"] == 1 and payload["missing_keys"] == 0


def test_a_composite_key_mixes_mapped_and_shared_columns(warehouse):
    result, payload = _reconcile_json("--key", "processor", "--key", KEY, "--sum", GROSS)

    assert result.exit_code == 0, result.output
    assert payload["key"] == ["processor", KEY]


def test_the_same_name_written_as_a_pair_is_one_column(warehouse):
    result, payload = _reconcile_json(
        "--key", KEY, "--key", "processor=processor", "--key", "processor"
    )

    assert result.exit_code == 0, result.output
    assert payload["key"] == [KEY, "processor"]


def test_two_totals_may_face_the_same_target_column(warehouse):
    _, payload = _reconcile_json("--sum", GROSS, "--sum", "fees=amount")

    assert payload["target"]["sums"][GROSS] == payload["target"]["sums"]["fees=amount"]
    assert [a["column"] for a in payload["anomalies"]] == ["fees=amount"]


def test_text_output_shows_the_pairs(warehouse):
    result = _reconcile(*MAPPED)

    assert result.exit_code == 0, result.output
    flat = " ".join(result.output.split())
    assert f"key {KEY}; totals of {GROSS}, {FEES}" in flat
    assert f"total {GROSS}" in flat


# ----- the window, on a timestamp in the source and a date in the target ----------------

def test_a_mapped_window_reads_each_side_against_its_own_type(warehouse):
    _execute(warehouse, f"DELETE FROM {TARGET} WHERE payment_date = DATE '{THIRD_DAY}'")
    window = ["--window-column", WINDOW_COLUMN, "--since", SECOND_DAY, "--until", THIRD_DAY]

    whole, _ = _reconcile_json(*MAPPED)
    clean_day, payload = _reconcile_json(*MAPPED, *window)
    broken_day, broken = _reconcile_json(
        *MAPPED, "--window-column", WINDOW_COLUMN, "--since", THIRD_DAY
    )

    assert whole.exit_code == 1
    assert clean_day.exit_code == 0, clean_day.output
    assert payload["source"]["row_count"] == payload["target"]["row_count"] == ROWS_PER_DAY
    assert payload["window"] == {
        "source_column": "created_at", "target_column": "payment_date",
        "since": SECOND_DAY, "until": THIRD_DAY,
    }
    assert broken_day.exit_code == 1 and broken["missing_keys"] == ROWS_PER_DAY


def test_the_window_label_shows_the_pair(warehouse):
    result = _reconcile(
        *MAPPED, "--window-column", WINDOW_COLUMN, "--since", SECOND_DAY, "--until", THIRD_DAY
    )

    assert f"{WINDOW_COLUMN} >= {SECOND_DAY} and < {THIRD_DAY}" in " ".join(result.output.split())


def test_a_mapped_window_column_missing_from_one_side_names_that_side(warehouse):
    result = _reconcile(
        "--window-column", "created_at=no_such_day", "--since", SECOND_DAY
    )

    assert result.exit_code == 1
    assert f"Window column no_such_day not found in {TARGET}" in result.output


def test_rollup_with_mapped_columns_and_a_window(warehouse):
    _execute(
        warehouse,
        "CREATE TABLE mart.daily AS SELECT payment_date, processor, SUM(amount) AS gross_amount "
        f"FROM {TARGET} GROUP BY payment_date, processor",
    )

    result = runner.invoke(
        app,
        ["reconcile", "--source", TARGET, "--target", "mart.daily", "--rollup",
         "--key", "payment_date", "--key", "processor", "--sum", "amount=gross_amount",
         "--window-column", "payment_date", "--since", SECOND_DAY, "--output", "json"],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["target"]["row_count"] == 3 * 3  # three days, three processors
    assert payload["sum"] == ["amount=gross_amount"]


# ----- arguments -----------------------------------------------------------------------

@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--key", "=payment_id"], "Empty key column"),
        (["--key", "charge_id="], "Empty key column"),
        (["--sum", "="], "Empty sum column"),
        (["--window-column", "=day", "--since", "1"], "Empty window column"),
    ],
)
def test_a_pair_with_an_empty_side_exits_1_before_connecting(monkeypatch, args, message):
    monkeypatch.delenv("SCHERLOK_CONNECTION", raising=False)

    result = _reconcile(*args)

    assert result.exit_code == 1
    assert message in result.output
    assert "No connection configured" not in result.output


def test_column_pair():
    assert ColumnPair.parse("amount", "sum") == ColumnPair("amount", "amount")
    assert ColumnPair.parse("gross=amount", "sum") == ColumnPair("gross", "amount")
    # Only the first `=` separates the names.
    assert ColumnPair.parse("a=b=c", "sum") == ColumnPair("a", "b=c")
    assert ColumnPair("gross", "amount").label == "gross=amount"
    assert ColumnPair("amount", "amount").label == "amount"


def test_split_columns():
    assert split_columns(["processor", "charge_id=payment_id"]) == (
        ["processor", "charge_id"], ["processor", "payment_id"]
    )
    assert split_columns([]) == ([], [])


def test_validate_reconcile_args_normalizes_pairs():
    keys, sums = validate_reconcile_args("a", "b", ["k=k", "k", "x=y"], ["s=t"], 0.0)

    assert keys == ["k", "x=y"] and sums == ["s=t"]


def test_validate_window_reads_a_pair():
    window = validate_window("created_at=payment_date", "2026-12-11", None)

    assert window == Window("created_at", "2026-12-11", None, "payment_date")
    assert window.columns == ColumnPair("created_at", "payment_date")
    assert validate_window("day=day", "1", None) == Window("day", "1")
    with pytest.raises(ValueError, match="A window on created_at=payment_date needs a since"):
        validate_window("created_at=payment_date", None, None)
