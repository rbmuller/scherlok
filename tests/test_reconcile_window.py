"""Tests for the `scherlok reconcile` window (#165): only a range of rows is compared.

End-to-end against a real DuckDB file, as `test_reconcile.py` is. The table has
one row per hour over five days, so a window of one day holds 24 rows, and a
fault planted in another day must stay out of it.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from typer.testing import CliRunner

from scherlok.cli import app
from scherlok.connectors.base import BaseConnector, RowWindow
from scherlok.detector.anomaly_types import MISSING_KEYS, ROW_COUNT_MISMATCH, SUM_MISMATCH
from scherlok.reconcile import (
    Window,
    parse_window_value,
    reconcile_tables,
    validate_window,
)

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None,
    reason="duckdb not installed",
)

runner = CliRunner(env={"NO_COLOR": "1"})

SOURCE = "raw.payments"
TARGET = "mart.payments"
DAYS = 5
ROWS_PER_DAY = 24
ROWS = DAYS * ROWS_PER_DAY
FIRST_DAY = date(2026, 12, 10)
CLEAN_DAY = FIRST_DAY + timedelta(days=1)
BROKEN_DAY = FIRST_DAY + timedelta(days=2)
PERCENT_COLUMN = "region_%"
UTC = timezone.utc

# One row per hour: `payment_id` is the hour since the first midnight.
CREATE_SOURCE = f"""
CREATE TABLE {SOURCE} AS
SELECT
    i AS payment_id,
    CAST(TIMESTAMP '{FIRST_DAY} 00:00:00' + to_hours(i) AS DATE) AS payment_date,
    TIMESTAMP '{FIRST_DAY} 00:00:00' + to_hours(i) AS created_at,
    CAST(TIMESTAMP '{FIRST_DAY} 00:00:00' + to_hours(i) AS TIMESTAMP WITH TIME ZONE) AS created_tz,
    CAST(i // {ROWS_PER_DAY} AS INTEGER) AS batch_id,
    strftime(TIMESTAMP '{FIRST_DAY} 00:00:00' + to_hours(i), '%Y-%m-%d') AS day_text,
    CAST(i AS DECIMAL(12, 2)) AS amount,
    i % 2 = 0 AS settled,
    'r' || (i % 3) AS "{PERCENT_COLUMN}"
FROM range({ROWS}) t(i)
"""
# Half of the broken day's rows are lost, and what is left of it is doubled.
BREAK_ONE_DAY = (
    f"DELETE FROM {TARGET} WHERE payment_date = DATE '{BROKEN_DAY}' AND payment_id % 2 = 0",
    f"UPDATE {TARGET} SET amount = amount * 2 WHERE payment_date = DATE '{BROKEN_DAY}'",
)


@pytest.fixture()
def warehouse(tmp_path, monkeypatch) -> Path:
    """`raw.payments` and a `mart.payments` copy that is wrong on one day only."""
    path = tmp_path / "warehouse.duckdb"
    _execute(
        path,
        "SET TimeZone = 'UTC'",
        "CREATE SCHEMA raw",
        "CREATE SCHEMA mart",
        CREATE_SOURCE,
        f"CREATE TABLE {TARGET} AS SELECT * FROM {SOURCE}",
        *BREAK_ONE_DAY,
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


def _scalar(path: Path, sql: str) -> object:
    import duckdb

    conn = duckdb.connect(str(path))
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.close()


def _reconcile(*args: str):
    return runner.invoke(
        app,
        ["reconcile", "--source", SOURCE, "--target", TARGET,
         "--key", "payment_id", "--sum", "amount", *args],
    )


def _window(column: str, since: object, until: object | None = None) -> list[str]:
    args = ["--window-column", column, "--since", str(since)]
    return args if until is None else [*args, "--until", str(until)]


def _reconcile_json(*args: str):
    result = _reconcile("--output", "json", *args)
    return result, json.loads(result.stdout)


def _day(day: date) -> list[str]:
    return _window("payment_date", day, day + timedelta(days=1))


# ----- what the window reads ----------------------------------------------------

def test_without_a_window_the_broken_day_fails_the_whole_table(warehouse):
    result, payload = _reconcile_json()

    assert result.exit_code == 1
    assert payload["window"] is None
    assert payload["source"]["row_count"] == ROWS


def test_a_window_on_a_clean_day_passes_and_reads_only_that_day(warehouse):
    result, payload = _reconcile_json(*_day(CLEAN_DAY))

    assert result.exit_code == 0, result.output
    assert payload["passed"] is True
    assert payload["source"]["row_count"] == payload["target"]["row_count"] == ROWS_PER_DAY
    assert payload["source"]["distinct_keys"] == ROWS_PER_DAY
    assert payload["missing_keys"] == payload["extra_keys"] == 0
    assert payload["window"] == {
        "source_column": "payment_date", "target_column": "payment_date",
        "since": str(CLEAN_DAY), "until": str(CLEAN_DAY + timedelta(days=1)),
    }


def test_a_window_on_the_broken_day_finds_every_fault(warehouse):
    result, payload = _reconcile_json(*_day(BROKEN_DAY))

    assert result.exit_code == 1
    assert [a["type"] for a in payload["anomalies"]] == [
        ROW_COUNT_MISMATCH, MISSING_KEYS, SUM_MISMATCH,
    ]
    assert payload["source"]["row_count"] == ROWS_PER_DAY
    assert payload["target"]["row_count"] == ROWS_PER_DAY // 2
    assert payload["missing_keys"] == ROWS_PER_DAY // 2


def test_the_window_is_half_open(warehouse):
    """`until` is excluded: the first hour of the next day is not in the window."""
    _, one_day = _reconcile_json(*_window("created_at", CLEAN_DAY, CLEAN_DAY + timedelta(days=1)))
    _, one_more_hour = _reconcile_json(
        *_window("created_at", CLEAN_DAY, f"{CLEAN_DAY + timedelta(days=1)}T00:00:01")
    )

    assert one_day["source"]["row_count"] == ROWS_PER_DAY
    assert one_more_hour["source"]["row_count"] == ROWS_PER_DAY + 1


def test_without_until_the_window_is_open_ended(warehouse):
    last_day = FIRST_DAY + timedelta(days=DAYS - 1)

    result, payload = _reconcile_json(*_window("payment_date", last_day))

    assert result.exit_code == 0, result.output
    assert payload["source"]["row_count"] == ROWS_PER_DAY
    assert payload["window"]["until"] is None


def test_a_row_dated_differently_on_each_side_is_reported_at_the_edge(warehouse):
    """Both sides of the anti-join are windowed, so the column must agree per row."""
    _execute(
        warehouse,
        f"UPDATE {TARGET} SET payment_date = DATE '{FIRST_DAY}' "
        f"WHERE payment_id = {ROWS_PER_DAY}",
    )

    _, clean_day = _reconcile_json(*_day(CLEAN_DAY))
    _, first_day = _reconcile_json(*_day(FIRST_DAY))

    assert clean_day["missing_keys"] == 1 and clean_day["extra_keys"] == 0
    assert first_day["missing_keys"] == 0 and first_day["extra_keys"] == 1


@pytest.mark.parametrize(
    ("column", "since", "until"),
    [
        ("payment_date", str(CLEAN_DAY), str(CLEAN_DAY + timedelta(days=1))),
        ("created_at", str(CLEAN_DAY), f"{CLEAN_DAY}T23:59:59.5"),
        ("created_at", f"{CLEAN_DAY}T00:00:00Z", f"{CLEAN_DAY + timedelta(days=1)}T00:00:00+00:00"),
        # 21:00 on the day before, three hours west of UTC, is this day's midnight.
        ("created_tz", f"{FIRST_DAY}T21:00:00-03:00", f"{CLEAN_DAY}T21:00:00-03:00"),
        ("created_tz", str(CLEAN_DAY), str(CLEAN_DAY + timedelta(days=1))),
        ("batch_id", "1", "2"),
        ("batch_id", "0.5", "1.5"),
        ("day_text", str(CLEAN_DAY), str(CLEAN_DAY + timedelta(days=1))),
    ],
)
def test_a_window_on_each_supported_column_type(warehouse, column, since, until):
    result, payload = _reconcile_json(*_window(column, since, until))

    assert result.exit_code == 0, result.output
    assert payload["source"]["row_count"] == payload["target"]["row_count"] == ROWS_PER_DAY
    assert payload["source"]["sums"]["amount"] == sum(range(ROWS_PER_DAY, 2 * ROWS_PER_DAY))


def test_unqualified_and_three_part_names_take_a_window(warehouse):
    _execute(
        warehouse,
        f"CREATE TABLE payments AS SELECT * FROM {SOURCE}",
        f"CREATE TABLE payments_copy AS SELECT * FROM {SOURCE}",
    )
    catalog = warehouse.stem

    for source, target in (
        ("payments", "payments_copy"),
        (f"{catalog}.raw.payments", f"{catalog}.main.payments"),
    ):
        result = runner.invoke(
            app,
            ["reconcile", "--source", source, "--target", target, "--key", "payment_id",
             "--output", "json", *_day(CLEAN_DAY)],
        )
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["source"]["row_count"] == ROWS_PER_DAY


def test_text_output_names_the_window(warehouse):
    result = _reconcile(*_day(CLEAN_DAY))

    assert result.exit_code == 0, result.output
    label = f"payment_date >= {CLEAN_DAY} and < {CLEAN_DAY + timedelta(days=1)}"
    assert result.output.count(label) >= 1
    assert "Reconcile passed" in result.output


# ----- the bounds are bound, never written into the SQL ---------------------------

@pytest.mark.parametrize(
    "hostile",
    [
        f"{CLEAN_DAY}' OR '1'='1",
        f"{CLEAN_DAY}'; DROP TABLE {SOURCE}; --",
        "%s",
        "[/red]",
    ],
)
def test_a_hostile_bound_on_a_text_column_is_only_a_value(warehouse, hostile):
    result, payload = _reconcile_json(*_window("day_text", hostile, hostile + "~"))

    assert result.exit_code == 0, result.output
    assert payload["source"]["row_count"] == payload["target"]["row_count"] == 0
    assert _scalar(warehouse, f"SELECT COUNT(*) FROM {SOURCE}") == ROWS


def test_a_hostile_bound_on_a_date_column_is_refused_before_any_table_is_read(warehouse):
    hostile = f"{CLEAN_DAY}' OR '1'='1"

    result = _reconcile(*_window("payment_date", hostile))

    assert result.exit_code == 1
    assert "Invalid since value" in result.output and "payment_date" in result.output


def test_a_percent_sign_in_the_window_column_name_works(warehouse):
    result, payload = _reconcile_json(*_window(PERCENT_COLUMN, "r1", "r2"))

    assert payload["window"]["source_column"] == PERCENT_COLUMN
    assert payload["source"]["row_count"] == ROWS // 3
    # The broken day lost its even ids, a third of which are in this region.
    assert payload["target"]["row_count"] == ROWS // 3 - ROWS_PER_DAY // 6
    assert result.exit_code == 1


# ----- arguments ------------------------------------------------------------------

@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--since", "2026-12-11"], "needs its column"),
        (["--until", "2026-12-12"], "needs its column"),
        (["--window-column", "payment_date"], "needs a since value"),
        (["--window-column", "", "--since", "1"], "Empty window column"),
    ],
)
def test_incomplete_window_arguments_exit_1_before_connecting(monkeypatch, args, message):
    monkeypatch.delenv("SCHERLOK_CONNECTION", raising=False)

    result = runner.invoke(app, ["reconcile", "--source", SOURCE, "--target", TARGET, *args])

    assert result.exit_code == 1
    assert message in result.output
    assert "No connection configured" not in result.output


@pytest.mark.parametrize(
    ("window", "message"),
    [
        (_window("no_such_column", "1"), f"Window column no_such_column not found in {SOURCE}"),
        (_window("payment_date", "12/11/2026"), "Invalid since value '12/11/2026'"),
        (_window("payment_date", "2026-12-11", "tomorrow"), "Invalid until value 'tomorrow'"),
        (_window("created_at", "noon"), "Invalid since value 'noon'"),
        (_window("batch_id", "one"), "Invalid since value 'one'"),
        (_window("batch_id", "nan"), "Invalid since value 'nan'"),
        (_window("payment_date", "2026-12-12", "2026-12-12"), "must come after since"),
        (_window("batch_id", "3", "2"), "must come after since"),
        (_window("settled", "true"), "Can't put a window on settled"),
    ],
)
def test_a_window_that_cannot_be_read_exits_1(warehouse, window, message):
    result = _reconcile(*window)

    assert result.exit_code == 1
    assert message in result.output
    assert "Traceback" not in result.output


def test_a_window_column_missing_from_the_target_names_the_target(warehouse):
    _execute(warehouse, f"ALTER TABLE {TARGET} DROP COLUMN batch_id")

    result = _reconcile(*_window("batch_id", "1"))

    assert result.exit_code == 1
    assert f"Window column batch_id not found in {TARGET}" in result.output


def test_validate_window():
    assert validate_window(None, None, None) is None
    assert validate_window("day", "2026-12-11", None) == Window("day", "2026-12-11")
    assert validate_window("day", "a", "b") == Window("day", "a", "b")
    for column, since, until in ((None, "a", None), (None, None, "b"), ("day", None, "b")):
        with pytest.raises(ValueError):
            validate_window(column, since, until)


# ----- reading a bound against a column type ---------------------------------------

MIDNIGHT = datetime(2026, 12, 11, tzinfo=UTC)


@pytest.mark.parametrize(
    ("text", "column_type", "expected"),
    [
        ("2026-12-11", "date", date(2026, 12, 11)),
        (" 2026-12-11 ", "DATE", date(2026, 12, 11)),
        ("2026-12-11", "timestamp without time zone", MIDNIGHT),
        ("2026-12-11", "TIMESTAMP_NTZ", MIDNIGHT),
        ("2026-12-11T00:00:00", "DATETIME", MIDNIGHT),
        ("2026-12-11 00:00:00", "datetime", MIDNIGHT),
        ("2026-12-11T00:00:00Z", "TIMESTAMP", MIDNIGHT),
        # Python 3.10 reads a fraction of three or six digits only.
        ("2026-12-11T00:00:00.5", "TIMESTAMP", MIDNIGHT + timedelta(milliseconds=500)),
        ("2026-12-11T00:00:00.25Z", "TIMESTAMP", MIDNIGHT + timedelta(milliseconds=250)),
        ("2026-12-11 00:00:00.123456789+00:00", "TIMESTAMP", MIDNIGHT.replace(microsecond=123456)),
        ("2026-12-10T21:00:00-03:00", "timestamp with time zone", MIDNIGHT),
        ("2026-12-11", "timestamp(3) without time zone", MIDNIGHT),
        ("42", "bigint", 42),
        ("42", "INT64", 42),
        ("-7", "NUMBER", -7),
        ("1.50", "DECIMAL(12,2)", Decimal("1.50")),
        ("1.50", "numeric(12,2)", Decimal("1.50")),
        ("r1", "character varying(20)", "r1"),
        ("1e3", "double precision", Decimal("1e3")),
        ("2026-12-11", "character varying", "2026-12-11"),
        ("r1", "VARCHAR", "r1"),
        ("r1", "STRING", "r1"),
        ("r1", "TEXT", "r1"),
        (" padded ", "text", " padded "),
    ],
)
def test_parse_window_value(text, column_type, expected):
    value = parse_window_value(text, column_type, "since", "day")

    assert value == expected and type(value) is type(expected)
    if isinstance(value, datetime):
        assert value.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    ("text", "column_type"),
    [
        ("2026-12-11T00:00:00", "date"),
        ("2026-13-01", "date"),
        ("yesterday", "timestamp"),
        ("", "timestamp"),
        ("1,5", "numeric"),
        ("inf", "double"),
        ("", "integer"),
    ],
)
def test_parse_window_value_refuses_text_the_type_cannot_hold(text, column_type):
    with pytest.raises(ValueError, match="Invalid until value"):
        parse_window_value(text, column_type, "until", "day")


@pytest.mark.parametrize(
    "column_type",
    [
        "boolean", "JSON", "TIME", "bytea", "interval",
        # A list or struct of a supported type is not one.
        "ARRAY<INT64>", "ARRAY<STRING>", "VARCHAR[]", "date[]", "timestamp with time zone[]",
        "STRUCT(a VARCHAR)", "STRUCT<day DATE>", "MAP(VARCHAR, INTEGER)", "ARRAY",
    ],
)
def test_parse_window_value_refuses_other_column_types(column_type):
    with pytest.raises(ValueError, match="Can't put a window on day"):
        parse_window_value("1", column_type, "since", "day")


# ----- the connector side ----------------------------------------------------------

@pytest.fixture()
def duck(warehouse):
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector(f"duckdb:///{warehouse}")
    assert connector.connect() is True
    yield connector
    connector.close()


@pytest.mark.parametrize(
    ("table", "column", "expected"),
    [
        (SOURCE, "payment_date", "DATE"),
        (SOURCE, "PAYMENT_DATE", "DATE"),
        ("RAW.Payments", "created_at", "TIMESTAMP"),
        (SOURCE, "created_tz", "TIMESTAMP WITH TIME ZONE"),
        (SOURCE, "amount", "DECIMAL(12,2)"),
        (SOURCE, PERCENT_COLUMN, "VARCHAR"),
        (SOURCE, "no_such_column", None),
        ("raw.no_such_table", "payment_date", None),
        ("payments", "payment_date", None),
    ],
)
def test_duckdb_reads_a_column_type_from_the_catalog(duck, table, column, expected):
    assert duck.get_column_type(table, column) == expected


def test_a_row_window_limits_every_reconcile_query(duck):
    day = RowWindow("payment_date", CLEAN_DAY, CLEAN_DAY + timedelta(days=1))

    assert duck.get_key_stats(SOURCE, [], day)["row_count"] == ROWS_PER_DAY
    assert duck.get_key_stats(SOURCE, ["payment_id"], day)["distinct_keys"] == ROWS_PER_DAY
    assert duck.get_column_sums(SOURCE, ["amount"], day)["amount"] == sum(
        range(ROWS_PER_DAY, 2 * ROWS_PER_DAY)
    )
    broken = RowWindow("payment_date", BROKEN_DAY, BROKEN_DAY + timedelta(days=1))
    # Windowed on the source only, the lost rows show; windowed on neither side
    # of the target, nothing does, because the other days hold every key.
    assert duck.count_unmatched_keys(SOURCE, TARGET, ["payment_id"], broken, broken) == (
        ROWS_PER_DAY // 2
    )
    assert duck.count_unmatched_keys(TARGET, SOURCE, ["payment_id"], broken, None) == 0


def test_reconcile_tables_takes_a_window(duck):
    result = reconcile_tables(
        duck, SOURCE, TARGET, key_columns=["payment_id"],
        window=Window("payment_date", str(CLEAN_DAY), str(CLEAN_DAY + timedelta(days=1))),
    )

    assert result.passed and result.source.row_count == ROWS_PER_DAY


class _Connector(BaseConnector):
    """A connector with nothing but the base behaviour."""

    connect = list_tables = get_row_count = get_columns = None
    get_column_stats = get_last_modified = None


@pytest.mark.parametrize(
    ("column_type", "keeps_zone"),
    [
        ("timestamp with time zone", True),
        ("TIMESTAMP_TZ", True),
        ("timestamp without time zone", False),
        ("DATETIME", False),
    ],
)
def test_a_timestamp_bound_loses_its_zone_only_for_a_column_without_one(column_type, keeps_zone):
    bound = _Connector("x://").window_parameter(MIDNIGHT, column_type)

    assert bound == (MIDNIGHT if keeps_zone else MIDNIGHT.replace(tzinfo=None))
    assert (bound.tzinfo is not None) is keeps_zone


def test_bounds_that_are_not_timestamps_are_bound_as_they_are():
    connector = _Connector("x://")

    for value in (date(2026, 12, 11), 3, Decimal("1.5"), "r1"):
        assert connector.window_parameter(value, "anything") is value


def test_a_connector_without_a_default_schema_refuses_an_unqualified_window():
    with pytest.raises(NotImplementedError, match="does not support a reconcile window"):
        _Connector("x://")._column_lookup("payments", "day")
