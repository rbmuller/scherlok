"""Reconcile queries on PostgreSQL, MySQL, BigQuery and Snowflake, with the driver mocked (#111).

DuckDB runs them for real in `test_reconcile.py`. Here each connector gets a
mocked driver: the tests check that every identifier is quoted in the
connector's dialect, hostile names included, that schema-qualified names
resolve, and that driver rows become the right counts and findings.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from scherlok.connectors.base import BaseConnector, InvalidTableNameError, RowWindow
from scherlok.detector.anomaly_types import (
    DUPLICATE_KEYS,
    MISSING_KEYS,
    ROW_COUNT_MISMATCH,
    SUM_MISMATCH,
)
from scherlok.reconcile import Window, reconcile_tables

DOUBLE_QUOTE = '"'
BACKTICK = "`"
# Would end a naive identifier and run a second statement.
HOSTILE_DOUBLE_QUOTE = 'orders"; DROP TABLE users; --'
HOSTILE_BACKTICK = "orders`; DROP TABLE users; --"
# A backslash first: escaping only the backtick would leave `\\` + "`", which closes it.
HOSTILE_BACKSLASH = "orders\\`; DROP TABLE users; --"

# Driver rows for one reconcile with a key and a sum column, in query order:
# source stats, source sums, target stats, target sums, missing keys, extra keys.
RECONCILE_ROWS = [
    {"table_rows": 10, "distinct_keys": 10, "duplicate_keys": 0, "keyed_rows": 10},
    {"sum_0": Decimal("100.00")},
    {"table_rows": 12, "distinct_keys": 9, "duplicate_keys": Decimal("2"), "keyed_rows": 12},
    {"sum_0": Decimal("130.00")},
    {"unmatched_keys": 1},
    {"unmatched_keys": 0},
]


@pytest.fixture()
def fake_pymysql():
    """A stand-in `pymysql`, so the MySQL connector imports without the driver."""
    fake = MagicMock()
    fake.Error = Exception
    saved = {name: sys.modules.get(name) for name in ("pymysql", "pymysql.cursors")}
    sys.modules["pymysql"] = fake
    sys.modules["pymysql.cursors"] = fake.cursors
    sys.modules.pop("scherlok.connectors.mysql", None)
    yield fake
    sys.modules.pop("scherlok.connectors.mysql", None)
    for name, module in saved.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _cursor_connector(connector: BaseConnector, rows: list[dict]) -> Callable[[], list[str]]:
    """Wire a DB-API connection whose cursor returns ``rows``; return the executed SQL."""
    cur = MagicMock()
    cur.fetchone.side_effect = rows
    ctx = MagicMock()
    ctx.__enter__ = MagicMock(return_value=cur)
    ctx.__exit__ = MagicMock(return_value=False)
    connector._conn = MagicMock()
    connector._conn.cursor.return_value = ctx
    return lambda: [call.args[0] for call in cur.execute.call_args_list]


def _query_connector(connector: BaseConnector, rows: list[dict]) -> Callable[[], list[str]]:
    """Mock ``_query`` (BigQuery, Snowflake) to return ``rows``; return the executed SQL."""
    query = MagicMock(side_effect=[[row] for row in rows])
    connector._query = query
    return lambda: [call.args[0] for call in query.call_args_list]


def _postgres(rows):
    from scherlok.connectors.postgres import PostgresConnector

    connector = PostgresConnector("postgresql://u:p@h/d")
    return connector, _cursor_connector(connector, rows)


def _mysql(rows):
    from scherlok.connectors.mysql import MySQLConnector

    connector = MySQLConnector("mysql://u:p@h:3306/shop")
    return connector, _cursor_connector(connector, rows)


def _bigquery(rows):
    from scherlok.connectors.bigquery import BigQueryConnector

    connector = BigQueryConnector("bigquery://proj/ds")
    return connector, _query_connector(connector, rows)


def _snowflake(rows):
    from scherlok.connectors.snowflake import SnowflakeConnector

    connector = SnowflakeConnector("snowflake://acct/db/schema")
    return connector, _query_connector(connector, rows)


CONNECTORS = {
    "postgres": _postgres,
    "mysql": _mysql,
    "bigquery": _bigquery,
    "snowflake": _snowflake,
}


@pytest.fixture(params=sorted(CONNECTORS))
def make_connector(request, fake_pymysql):
    return CONNECTORS[request.param]


def _outside_identifiers(sql: str, quote: str, *, backslash_escapes: bool = False) -> str:
    """``sql`` with every quoted identifier cut out, so injected SQL would remain."""
    outside: list[str] = []
    index = 0
    while index < len(sql):
        if sql[index] != quote:
            outside.append(sql[index])
            index += 1
            continue
        index += 1
        while True:
            assert index < len(sql), f"unterminated identifier in {sql!r}"
            char = sql[index]
            if backslash_escapes and char == "\\":
                index += 2
            elif char == quote and not backslash_escapes and sql[index + 1:index + 2] == quote:
                index += 2
            elif char == quote:
                index += 1
                break
            else:
                index += 1
    return "".join(outside)


def _assert_contained(sql: str, quote: str, *, backslash_escapes: bool = False) -> None:
    outside = _outside_identifiers(sql, quote, backslash_escapes=backslash_escapes)
    assert ";" not in outside and "DROP" not in outside.upper(), sql


# ----- every connector ----------------------------------------------------------

def test_full_reconcile_reads_driver_rows_into_findings(make_connector):
    connector, executed = make_connector(RECONCILE_ROWS)

    result = reconcile_tables(
        connector, "raw.orders", "mart.orders", key_columns=["order_id"], sum_columns=["amount"]
    )

    assert len(executed()) == len(RECONCILE_ROWS)
    payload = result.to_dict()
    assert payload["target"] == {
        "table": "mart.orders", "row_count": 12, "null_keys": 0, "distinct_keys": 9,
        "duplicate_keys": 2, "duplicate_rows": 3, "sums": {"amount": 130},
    }
    assert payload["missing_keys"] == 1 and payload["extra_keys"] == 0
    assert [a["type"] for a in payload["anomalies"]] == [
        ROW_COUNT_MISMATCH, DUPLICATE_KEYS, MISSING_KEYS, SUM_MISMATCH,
    ]
    assert payload["passed"] is False


def test_row_count_without_a_key_is_one_query(make_connector):
    connector, executed = make_connector([{"table_rows": 7}])

    stats = connector.get_key_stats("orders")

    assert stats == {
        "row_count": 7, "null_keys": None, "distinct_keys": None,
        "duplicate_keys": None, "duplicate_rows": None,
    }
    assert len(executed()) == 1
    assert "GROUP BY" not in executed()[0]


def test_no_sum_columns_runs_no_query(make_connector):
    connector, executed = make_connector([])

    assert connector.get_column_sums("orders", []) == {}
    assert executed() == []


def test_queries_read_aggregates_only(make_connector):
    connector, executed = make_connector(RECONCILE_ROWS)

    reconcile_tables(connector, "a", "b", key_columns=["k"], sum_columns=["amount"])

    for sql in executed():
        assert sql.startswith("SELECT COUNT(*)") or sql.startswith("SELECT r.") or (
            sql.startswith("SELECT SUM(")
        ), sql
        assert "MIN(" not in sql and "MAX(" not in sql and "LIMIT" not in sql


# ----- quoting per dialect ------------------------------------------------------

def test_postgres_quotes_hostile_names():
    connector, executed = _postgres([{"unmatched_keys": 0}])

    connector.count_unmatched_keys(
        f"raw.{HOSTILE_DOUBLE_QUOTE}", "mart.orders", [HOSTILE_DOUBLE_QUOTE]
    )

    sql = executed()[0]
    assert '"raw"."orders""; DROP TABLE users; --"' in sql
    assert 's."orders""; DROP TABLE users; --" IS NOT NULL' in sql
    _assert_contained(sql, DOUBLE_QUOTE)


def test_mysql_quotes_hostile_names_in_backticks(fake_pymysql):
    connector, executed = _mysql([{"sum_0": Decimal("1.50")}])

    sums = connector.get_column_sums(f"shop.{HOSTILE_BACKTICK}", [HOSTILE_BACKTICK])

    sql = executed()[0]
    assert "`shop`.`orders``; DROP TABLE users; --`" in sql
    assert "SUM(`orders``; DROP TABLE users; --`)" in sql
    assert sums == {HOSTILE_BACKTICK: Decimal("1.50")}
    _assert_contained(sql, BACKTICK)


def test_mysql_rejects_a_three_part_name(fake_pymysql):
    connector, executed = _mysql([])

    with pytest.raises(InvalidTableNameError):
        connector.get_key_stats("db.schema.orders")
    assert executed() == []


@pytest.mark.parametrize("hostile", [HOSTILE_BACKTICK, HOSTILE_BACKSLASH])
def test_bigquery_escapes_backticks_and_backslashes(hostile):
    connector, executed = _bigquery([{"table_rows": 1}])

    connector.get_key_stats(hostile)

    sql = executed()[0]
    assert sql.startswith("SELECT COUNT(*) AS table_rows FROM `proj`.`ds`.`")
    _assert_contained(sql, BACKTICK, backslash_escapes=True)


@pytest.mark.parametrize(
    ("table", "expected"),
    [
        ("orders", "`proj`.`ds`.`orders`"),
        ("other_ds.orders", "`proj`.`other_ds`.`orders`"),
        ("other-proj.other_ds.orders", "`other-proj`.`other_ds`.`orders`"),
    ],
)
def test_bigquery_fills_in_the_project_and_dataset(table, expected):
    connector, executed = _bigquery([{"table_rows": 1}])

    connector.get_key_stats(table)

    assert executed()[0].endswith(f"FROM {expected}")


def test_snowflake_upper_cases_and_quotes_every_part():
    connector, executed = _snowflake([{"unmatched_keys": 2}])

    unmatched = connector.count_unmatched_keys(
        HOSTILE_DOUBLE_QUOTE, "raw.orders", ["order_id", "line_no"]
    )

    sql = executed()[0]
    assert unmatched == 2
    assert '"DB"."SCHEMA"."ORDERS""; DROP TABLE USERS; --"' in sql
    assert '"DB"."RAW"."ORDERS"' in sql
    assert 'o."ORDER_ID" = s."ORDER_ID" AND o."LINE_NO" = s."LINE_NO"' in sql
    _assert_contained(sql, DOUBLE_QUOTE)


def test_snowflake_three_part_name_overrides_the_connection():
    connector, executed = _snowflake([{"table_rows": 1}])

    connector.get_key_stats("other_db.raw.orders")

    assert executed()[0].endswith('FROM "OTHER_DB"."RAW"."ORDERS"')


# ----- a connector without reconcile support ------------------------------------

class _MinimalConnector(BaseConnector):
    """Implements only the abstract methods, like a third-party connector might."""

    def connect(self) -> bool:
        return True

    def list_tables(self) -> list[str]:
        return []

    def get_row_count(self, table: str) -> int:
        return 0

    def get_columns(self, table: str) -> list[dict]:
        return []

    def get_column_stats(self, table: str, column: str) -> dict:
        return {}

    def get_last_modified(self, table: str) -> datetime | None:
        return None


def test_a_connector_without_reconcile_support_says_so():
    with pytest.raises(NotImplementedError, match="_MinimalConnector does not support reconcile"):
        reconcile_tables(_MinimalConnector("x://"), "a", "b")


def test_an_anti_join_needs_a_key(make_connector):
    connector, executed = make_connector([])

    with pytest.raises(ValueError, match="at least one key column"):
        connector.count_unmatched_keys("a", "b", [])
    assert executed() == []


# ----- the window (#165): bound values, in placeholder order ------------------------

WINDOW = Window("day", "2026-12-15", "2026-12-16")
SINCE, UNTIL = date(2026, 12, 15), date(2026, 12, 16)
# Driver rows for a windowed reconcile: each side's window column type, then
# the six rows of `RECONCILE_ROWS`.
WINDOWED_ROWS = [{"column_type": "date"}, {"column_type": "DATE"}, *RECONCILE_ROWS]
TYPE_LOOKUPS = 2
PERCENT_PLACEHOLDER = "%s"
PERCENT_COLUMN = "growth_%"


def _calls(connector: BaseConnector) -> list[tuple[str, list]]:
    """Each executed query with the values the driver was given, in order."""
    query = connector.__dict__.get("_query")
    if isinstance(query, MagicMock):
        executed = query.call_args_list
    else:
        cursor = connector._conn.cursor.return_value.__enter__.return_value
        executed = cursor.execute.call_args_list
    return [
        (call.args[0], list(call.args[1]) if len(call.args) > 1 and call.args[1] else [])
        for call in executed
    ]


def _values(parameters: list) -> list:
    """Bound values alone: BigQuery passes (name, type, value), the others the value."""
    return [item[2] if isinstance(item, tuple) else item for item in parameters]


def test_a_window_binds_its_bounds_in_placeholder_order(make_connector):
    connector, _ = make_connector(WINDOWED_ROWS)

    result = reconcile_tables(
        connector, "raw.orders", "mart.orders",
        key_columns=["order_id"], sum_columns=["amount"], window=WINDOW,
    )

    calls = _calls(connector)
    assert len(calls) == len(WINDOWED_ROWS)
    assert result.to_dict()["window"]["since"] == WINDOW.since
    one_window, two_windows = [SINCE, UNTIL], [SINCE, UNTIL, SINCE, UNTIL]
    # Stats count the table twice and the anti-joins read both tables.
    expected = [two_windows, one_window, two_windows, one_window, two_windows, two_windows]
    for (sql, parameters), bound in zip(calls[TYPE_LOOKUPS:], expected, strict=True):
        assert _values(parameters) == bound, sql
        assert WINDOW.since not in sql and WINDOW.until not in sql
        placeholders = [connector._parameter_placeholder(index) for index in range(len(bound))]
        if placeholders[0] == PERCENT_PLACEHOLDER:
            assert sql.count(PERCENT_PLACEHOLDER) == len(bound)
        else:
            positions = [sql.index(placeholder) for placeholder in placeholders]
            assert positions == sorted(positions)


def test_a_windowed_reconcile_still_reads_aggregates_only(make_connector):
    connector, _ = make_connector(WINDOWED_ROWS)

    reconcile_tables(connector, "a", "b", key_columns=["k"], sum_columns=["amount"], window=WINDOW)

    for sql, _parameters in _calls(connector)[TYPE_LOOKUPS:]:
        assert sql.startswith(("SELECT COUNT(*)", "SELECT r.", "SELECT SUM(")), sql
        assert "MIN(" not in sql and "MAX(" not in sql and "LIMIT" not in sql


def test_without_a_window_nothing_is_bound_and_no_type_is_looked_up(make_connector):
    connector, _ = make_connector(RECONCILE_ROWS)

    reconcile_tables(connector, "a", "b", key_columns=["k"], sum_columns=[PERCENT_COLUMN])

    calls = _calls(connector)
    assert len(calls) == len(RECONCILE_ROWS)
    for sql, parameters in calls:
        assert parameters == [] and "column_type" not in sql
        # With nothing bound the driver reads no placeholders, so `%` stays single.
        assert "%%" not in sql


def test_a_window_on_a_source_only_filters_that_table(make_connector):
    connector, _ = make_connector([{"unmatched_keys": 0}])

    connector.count_unmatched_keys("a", "b", ["k"], RowWindow("day", SINCE, UNTIL), None)

    sql, parameters = _calls(connector)[0]
    outer, inner = sql.split("NOT EXISTS")
    assert _values(parameters) == [SINCE, UNTIL]
    assert ">=" in outer and ">=" not in inner


def test_an_open_window_binds_one_value(make_connector):
    connector, _ = make_connector([{"table_rows": 3}])

    connector.get_key_stats("orders", [], RowWindow("day", SINCE))

    sql, parameters = _calls(connector)[0]
    assert _values(parameters) == [SINCE]
    assert ">=" in sql and "<" not in sql.replace("<=", "")


@pytest.mark.parametrize(
    ("name", "doubled"),
    [("postgres", True), ("mysql", True), ("snowflake", True), ("bigquery", False)],
)
def test_a_percent_sign_in_a_name_is_doubled_only_for_percent_placeholders(
    name, doubled, fake_pymysql
):
    connector, _ = CONNECTORS[name]([{"sum_0": Decimal("1")}])

    connector.get_column_sums("orders", [PERCENT_COLUMN], RowWindow(PERCENT_COLUMN, "a", "b"))

    sql, parameters = _calls(connector)[0]
    assert _values(parameters) == ["a", "b"]
    assert ("%%" in sql) is doubled
    assert sql.upper().count("GROWTH_%%" if doubled else "GROWTH_%") == 3


def test_postgres_looks_up_a_column_type_in_pg_catalog():
    """Not information_schema, which has no materialized views."""
    connector, _ = _postgres(
        [{"column_type": "timestamp(3) with time zone"}, {"column_type": None}]
    )

    assert connector.get_column_type("raw.orders", "day") == "timestamp(3) with time zone"
    assert connector.get_column_type("orders", "day") is None

    (sql, qualified), (_, unqualified) = _calls(connector)
    assert sql.startswith(
        "SELECT MAX(pg_catalog.format_type(a.atttypid, a.atttypmod)) AS column_type "
        "FROM pg_catalog.pg_attribute AS a "
    )
    assert "n.nspname = %s AND c.relname = %s AND a.attname = %s" in sql
    assert "a.attnum > 0 AND NOT a.attisdropped" in sql
    assert "information_schema" not in sql
    assert qualified == ["raw", "orders", "day"]
    assert unqualified == ["public", "orders", "day"]


def test_mysql_looks_up_a_column_type_in_the_connection_database(fake_pymysql):
    connector, _ = _mysql([{"column_type": "datetime"}, {"column_type": "date"}])

    assert connector.get_column_type("orders", "day") == "datetime"
    assert connector.get_column_type("other.orders", "day") == "date"

    (sql, unqualified), (_, qualified) = _calls(connector)
    assert "FROM information_schema.columns WHERE table_schema = %s" in sql
    assert unqualified == ["shop", "orders", "day"]
    assert qualified == ["other", "orders", "day"]


def test_snowflake_looks_up_a_column_type_in_the_tables_own_database():
    connector, _ = _snowflake([{"column_type": "TIMESTAMP_NTZ"}, {"column_type": "DATE"}])

    assert connector.get_column_type("orders", "day") == "TIMESTAMP_NTZ"
    assert connector.get_column_type("other_db.raw.orders", "day") == "DATE"

    (sql, unqualified), (other_sql, qualified) = _calls(connector)
    assert 'FROM "DB".information_schema.columns WHERE table_schema = %s' in sql
    assert unqualified == ["SCHEMA", "ORDERS", "DAY"]
    assert 'FROM "OTHER_DB".information_schema.columns' in other_sql
    assert qualified == ["RAW", "ORDERS", "DAY"]


def test_bigquery_looks_up_a_column_type_in_the_tables_own_dataset():
    connector, _ = _bigquery([{"column_type": "TIMESTAMP"}])

    assert connector.get_column_type("other_ds.orders", "Day") == "TIMESTAMP"

    sql, parameters = _calls(connector)[0]
    assert sql == (
        "SELECT MAX(data_type) AS column_type FROM `proj`.`other_ds`.INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_schema = @p0 AND table_name = @p1 AND LOWER(column_name) = LOWER(@p2)"
    )
    assert parameters == [
        ("p0", "STRING", "other_ds"), ("p1", "STRING", "orders"), ("p2", "STRING", "Day"),
    ]


@pytest.mark.parametrize(
    ("column_type", "parameter_type", "aware"),
    [("TIMESTAMP", "TIMESTAMP", True), ("DATETIME", "DATETIME", False), ("DATE", "DATE", None)],
)
def test_bigquery_binds_a_window_with_the_type_of_its_column(column_type, parameter_type, aware):
    connector, _ = _bigquery([{"column_type": column_type}] * 2 + [{"table_rows": 1}] * 2)

    reconcile_tables(connector, "a", "b", window=Window("day", "2026-12-15"))

    sql, parameters = _calls(connector)[TYPE_LOOKUPS]
    assert "WHERE `day` >= @p0" in sql
    [(name, sent_type, value)] = parameters
    assert (name, sent_type) == ("p0", parameter_type)
    if aware is None:
        assert value == SINCE
    else:
        assert value.replace(tzinfo=None) == datetime(2026, 12, 15)
        assert (value.tzinfo is not None) is aware


def test_a_window_column_one_table_lacks_stops_before_any_table_is_read(make_connector):
    connector, _ = make_connector([{"column_type": "date"}, {"column_type": None}])

    with pytest.raises(ValueError, match="Window column day not found in mart.orders"):
        reconcile_tables(connector, "raw.orders", "mart.orders", window=WINDOW)

    assert len(_calls(connector)) == TYPE_LOOKUPS


# ----- rollup (#165): same queries, another comparison --------------------------------

# Source: 30 rows over 10 keys. Target: one row per key.
ROLLUP_ROWS = [
    {"table_rows": 30, "distinct_keys": 10, "duplicate_keys": 10, "keyed_rows": 30},
    {"table_rows": 10, "distinct_keys": 10, "duplicate_keys": 0, "keyed_rows": 10},
    {"unmatched_keys": 0},
    {"unmatched_keys": 0},
]


def test_rollup_compares_target_rows_with_source_keys_using_the_same_queries(make_connector):
    plain, plain_executed = make_connector(ROLLUP_ROWS)
    rolled, rolled_executed = make_connector(ROLLUP_ROWS)

    same_grain = reconcile_tables(plain, "raw.lines", "mart.orders", key_columns=["order_id"])
    rollup = reconcile_tables(
        rolled, "raw.lines", "mart.orders", key_columns=["order_id"], rollup=True
    )

    assert [a["type"] for a in same_grain.anomalies] == [ROW_COUNT_MISMATCH]
    assert rollup.passed and rollup.to_dict()["rollup"] is True
    assert rolled_executed() == plain_executed()


# ----- columns named differently on each side (#165) -----------------------------------

MAPPED_ROWS = [
    {"table_rows": 10, "distinct_keys": 10, "duplicate_keys": 0, "keyed_rows": 10},
    {"sum_0": Decimal("100.00")},
    {"table_rows": 10, "distinct_keys": 10, "duplicate_keys": 0, "keyed_rows": 10},
    {"sum_0": Decimal("100.00")},
    {"unmatched_keys": 0},
    {"unmatched_keys": 0},
]


def test_each_side_is_queried_with_its_own_column_names(make_connector):
    connector, executed = make_connector(MAPPED_ROWS)

    result = reconcile_tables(
        connector, "raw.charges", "mart.payments",
        key_columns=["charge_id=payment_id"], sum_columns=["gross=amount"],
    )

    source_stats, source_sums, target_stats, target_sums, missing, extra = (
        sql.upper() for sql in executed()
    )
    assert "CHARGE_ID" in source_stats and "PAYMENT_ID" not in source_stats
    assert "PAYMENT_ID" in target_stats and "CHARGE_ID" not in target_stats
    assert "GROSS" in source_sums and "AMOUNT" not in source_sums
    assert "AMOUNT" in target_sums and "GROSS" not in target_sums
    # The outer table is `s`, the other one `o`.
    assert missing.count("S.") == missing.count("CHARGE_ID")
    assert missing.count("O.") == missing.count("PAYMENT_ID") == 1
    assert extra.count("S.") == extra.count("PAYMENT_ID")
    assert extra.count("O.") == extra.count("CHARGE_ID") == 1
    assert result.passed
    assert result.to_dict()["source"]["sums"] == {"gross=amount": 100}


def test_postgres_joins_a_key_named_differently_in_each_table():
    connector, executed = _postgres([{"unmatched_keys": 0}])

    connector.count_unmatched_keys(
        "raw.charges", "mart.payments", ["processor", "charge_id"],
        other_key_columns=["processor", "payment_id"],
    )

    sql = executed()[0]
    assert 'SELECT DISTINCT s."processor", s."charge_id" FROM "raw"."charges" AS s' in sql
    assert 's."processor" IS NOT NULL AND s."charge_id" IS NOT NULL' in sql
    assert 'o."processor" = s."processor" AND o."payment_id" = s."charge_id"' in sql


def test_a_key_with_a_different_number_of_columns_on_each_side_is_refused(make_connector):
    connector, executed = make_connector([])

    with pytest.raises(ValueError, match="different number of columns"):
        connector.count_unmatched_keys("a", "b", ["k"], other_key_columns=["k", "j"])
    assert executed() == []
