"""Tests for the read-only MCP tool `reconcile` (#111), on a real in-memory DuckDB."""

from __future__ import annotations

import importlib.util
import json

import pytest

from scherlok.detector.anomaly_types import DUPLICATE_KEYS, ROW_COUNT_MISMATCH, SUM_MISMATCH
from scherlok.detector.fields import DETAIL_FIELDS

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None, reason="duckdb not installed"
)

SENTINEL = "SENTINEL-KEY"
ROWS = 100


@pytest.fixture()
def duck_connector():
    """`orders` with sentinel keys, a clean copy and a copy that fans out."""
    from scherlok.connectors.duckdb import DuckDBConnector

    conn = DuckDBConnector("duckdb:///:memory:")
    assert conn.connect() is True
    execute = conn._conn.execute
    execute("CREATE TABLE orders (order_id VARCHAR, amount DECIMAL(10, 2))")
    execute(
        f"INSERT INTO orders SELECT '{SENTINEL}-' || i, i * 1.5 FROM range(1, {ROWS + 1}) t(i)"
    )
    execute("CREATE TABLE orders_copy AS SELECT * FROM orders")
    execute("CREATE TABLE orders_fanned AS SELECT * FROM orders UNION ALL "
            "SELECT * FROM orders WHERE amount < 15")
    return conn


@pytest.fixture()
def server(monkeypatch, duck_connector, isolated_scherlok_dir):
    from scherlok.mcp import server

    monkeypatch.setenv("SCHERLOK_CONNECTION", "duckdb:///:memory:")
    monkeypatch.setattr(server, "get_connector", lambda _cs: duck_connector)
    # Re-connecting an in-memory DuckDB would replace it with an empty one.
    monkeypatch.setattr(duck_connector, "connect", lambda: True)
    return server


def test_a_clean_copy_passes(server):
    out = server.reconcile(
        "orders", "orders_copy", key_columns=["order_id"], sum_columns=["amount"]
    )

    assert out["passed"] is True
    assert out["anomalies"] == [] and out["truncated"] is False
    assert out["target"]["row_count"] == ROWS


def test_a_fan_out_fails_with_structured_findings(server):
    out = server.reconcile(
        "orders", "orders_fanned", key_columns=["order_id"], sum_columns=["amount"]
    )

    assert out["passed"] is False
    assert out["critical"] == 3
    assert [a["type"] for a in out["anomalies"]] == [
        ROW_COUNT_MISMATCH, DUPLICATE_KEYS, SUM_MISMATCH,
    ]
    for anomaly in out["anomalies"]:
        assert set(DETAIL_FIELDS) <= set(anomaly)
    assert SENTINEL not in json.dumps(out)


def test_tables_must_be_listed_by_list_tables(server, duck_connector):
    duck_connector._conn.execute("CREATE SCHEMA raw")
    duck_connector._conn.execute("CREATE TABLE raw.orders AS SELECT * FROM orders")

    with pytest.raises(ValueError, match="not found"):
        server.reconcile("orders", "ghost")
    # Visible to SQL, but not listed: the tool only reaches what list_tables shows.
    with pytest.raises(ValueError, match="not found"):
        server.reconcile("raw.orders", "orders_copy")


def test_columns_missing_from_either_table_are_named(server, duck_connector):
    duck_connector._conn.execute("ALTER TABLE orders ADD COLUMN fee DOUBLE")

    with pytest.raises(ValueError, match=r"Columns not found in orders: \['revenue'\]"):
        server.reconcile("orders", "orders_copy", sum_columns=["revenue"])
    # Matched case-insensitively, so `AMOUNT` is found; `fee` is only in the source.
    with pytest.raises(ValueError, match=r"Columns not found in orders_copy: \['fee'\]"):
        server.reconcile("orders", "orders_copy", sum_columns=["AMOUNT", "fee"])


def test_invalid_arguments_fail_before_connecting(server, monkeypatch):
    monkeypatch.setattr(server, "_connect", lambda: pytest.fail("must not connect"))

    with pytest.raises(ValueError, match="different tables"):
        server.reconcile("orders", "orders")
    with pytest.raises(ValueError, match="Tolerance"):
        server.reconcile("orders", "orders_copy", tolerance=-1.0)


def test_nothing_is_saved(server, isolated_scherlok_dir):
    server.reconcile("orders", "orders_fanned", key_columns=["order_id"])

    assert not isolated_scherlok_dir.exists()


# ----- the window (#165) ---------------------------------------------------------

DAY_ROWS = 10


@pytest.fixture()
def dated(duck_connector):
    """`orders` and its copy get a `day`, ten rows each; the copy loses one day's rows."""
    execute = duck_connector._conn.execute
    for table in ("orders", "orders_copy"):
        execute(f"ALTER TABLE {table} ADD COLUMN day DATE")
        execute(
            f"UPDATE {table} SET day = DATE '2026-12-10' + CAST("
            f"(CAST(replace(order_id, '{SENTINEL}-', '') AS INTEGER) - 1) // {DAY_ROWS} AS INTEGER)"
        )
    execute("DELETE FROM orders_copy WHERE day = DATE '2026-12-12'")
    return duck_connector


def test_a_window_limits_the_reconcile_to_its_rows(server, dated):
    clean = server.reconcile(
        "orders", "orders_copy", key_columns=["order_id"], sum_columns=["amount"],
        window_column="day", since="2026-12-11", until="2026-12-12",
    )
    broken = server.reconcile(
        "orders", "orders_copy", key_columns=["order_id"],
        window_column="day", since="2026-12-12", until="2026-12-13",
    )

    assert clean["passed"] is True
    assert clean["source"]["row_count"] == clean["target"]["row_count"] == DAY_ROWS
    assert clean["window"] == {
        "source_column": "day", "target_column": "day",
        "since": "2026-12-11", "until": "2026-12-12",
    }
    assert broken["passed"] is False and broken["missing_keys"] == DAY_ROWS
    assert SENTINEL not in json.dumps(broken)


def test_a_window_column_must_be_in_both_tables(server, dated):
    dated._conn.execute("ALTER TABLE orders_copy DROP COLUMN day")

    with pytest.raises(ValueError, match=r"Columns not found in orders_copy: \['day'\]"):
        server.reconcile("orders", "orders_copy", window_column="day", since="2026-12-11")


def test_window_arguments_are_checked_before_connecting(server, monkeypatch):
    monkeypatch.setattr(server, "_connect", lambda: pytest.fail("must not connect"))

    with pytest.raises(ValueError, match="needs its column"):
        server.reconcile("orders", "orders_copy", since="2026-12-11")
    with pytest.raises(ValueError, match="needs a since value"):
        server.reconcile("orders", "orders_copy", window_column="day")


def test_a_window_bound_that_is_not_a_date_is_refused(server, dated):
    with pytest.raises(ValueError, match="Invalid since value"):
        server.reconcile(
            "orders", "orders_copy", window_column="day", since="2026-12-11' OR '1'='1"
        )


# ----- rollup (#165) -------------------------------------------------------------------

def test_rollup_reconciles_an_aggregate(server, duck_connector):
    duck_connector._conn.execute(
        "CREATE TABLE order_lines AS SELECT order_id, amount / 2 AS amount FROM orders "
        "UNION ALL SELECT order_id, amount / 2 FROM orders"
    )

    same_grain = server.reconcile("order_lines", "orders", key_columns=["order_id"])
    rollup = server.reconcile(
        "order_lines", "orders", key_columns=["order_id"], sum_columns=["amount"], rollup=True
    )

    assert same_grain["passed"] is False
    assert [a["type"] for a in same_grain["anomalies"]] == [ROW_COUNT_MISMATCH]
    assert rollup["passed"] is True and rollup["rollup"] is True


def test_rollup_needs_a_key_before_connecting(server, monkeypatch):
    monkeypatch.setattr(server, "_connect", lambda: pytest.fail("must not connect"))

    with pytest.raises(ValueError, match="A rollup needs a key"):
        server.reconcile("orders", "orders_copy", sum_columns=["amount"], rollup=True)


# ----- columns named differently on each side (#165) -----------------------------------

@pytest.fixture()
def renamed(duck_connector):
    """`payments`: the rows of `orders` under other column names."""
    duck_connector._conn.execute(
        "CREATE TABLE payments AS SELECT order_id AS payment_id, amount AS gross FROM orders"
    )
    return duck_connector


def test_columns_named_differently_reconcile(server, renamed):
    out = server.reconcile(
        "orders", "payments", key_columns=["order_id=payment_id"], sum_columns=["amount=gross"]
    )

    assert out["passed"] is True
    assert out["key"] == ["order_id=payment_id"] and out["sum"] == ["amount=gross"]
    assert out["source"]["sums"] == out["target"]["sums"]


def test_each_side_of_a_pair_must_exist_in_its_own_table(server, renamed):
    with pytest.raises(ValueError, match=r"Columns not found in payments: \['order_id'\]"):
        server.reconcile("orders", "payments", key_columns=["order_id"])
    with pytest.raises(ValueError, match=r"Columns not found in orders: \['total'\]"):
        server.reconcile("orders", "payments", sum_columns=["total=gross"])
    with pytest.raises(ValueError, match=r"Columns not found in payments: \['day'\]"):
        server.reconcile(
            "orders", "payments", window_column="order_id=day", since="2026-12-11"
        )
