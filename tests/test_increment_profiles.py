"""Regression coverage for append-only increment profiles (#155)."""

from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone

import pytest

from scherlok.detector.adaptive import ADAPTIVE_HISTORY_LIMIT
from scherlok.detector.anomaly_types import (
    DISTRIBUTION_SHIFT,
    NULL_RATE_CHANGE,
    TABLE_EMPTY,
    VOLUME_DROP,
)
from scherlok.detector.severity import Severity
from scherlok.profiler.freshness import (
    FRESHNESS_COLUMN,
    FRESHNESS_SOURCE,
    LAST_MODIFIED,
    SOURCE_METADATA,
)
from scherlok.service import (
    INCREMENT_WATERMARK_PROFILE_PREFIX,
    TableReading,
    profile_and_detect,
    save_reading,
)
from scherlok.store.sqlite import ProfileStore

requires_duckdb = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None, reason="duckdb not installed"
)


def _setup(tmp_path, *, save_baseline=True, reading_value=1.0):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    db = tmp_path / "warehouse.duckdb"
    connector = DuckDBConnector("duckdb:///:memory:")
    connector._conn = duckdb.connect(str(db))
    start = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=1)
    connector._conn.execute(
        "CREATE TABLE orders AS "
        "SELECT i AS id, ? + i * INTERVAL '1 second' AS updated_at, "
        "CASE WHEN i % 25 = 0 THEN NULL ELSE ? END AS reading "
        "FROM range(100000) t(i)",
        [start, reading_value],
    )
    store = ProfileStore(tmp_path / "profiles.db")
    if save_baseline:
        profile_and_detect(connector, store, "orders")
    latest = start + timedelta(seconds=99_999)
    return connector, store, latest


def _append(connector, start_id, row_count, loaded_at, null_count, reading_value=1.0):
    connector._conn.execute(
        "INSERT INTO orders "
        "SELECT i, ?, CASE WHEN i - ? < ? THEN NULL ELSE ? END "
        "FROM range(?, ?) t(i)",
        [loaded_at, start_id, null_count, reading_value, start_id, start_id + row_count],
    )


def _increment_history(store):
    return store.get_profile_history(
        "orders", "increment", days=None, limit=ADAPTIVE_HISTORY_LIMIT
    )


@requires_duckdb
def test_increment_volume_detects_small_batch_after_regular_loads(tmp_path):
    connector, store, latest = _setup(tmp_path)

    row_counts = [990, 1010, 1000, 1020, 980]
    next_id = 100_000
    for index, row_count in enumerate(row_counts):
        _append(connector, next_id, row_count, latest + timedelta(seconds=index + 1), 0)
        next_id += row_count
        anomalies, _ = profile_and_detect(connector, store, "orders")
        assert not any(
            anomaly["type"] == VOLUME_DROP and anomaly.get("current") == row_count
            for anomaly in anomalies
        )

    assert len(_increment_history(store)) == 5

    _append(connector, next_id, 100, latest + timedelta(seconds=6), 0)
    anomalies, _ = profile_and_detect(connector, store, "orders")

    assert any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 100
        for anomaly in anomalies
    )


@requires_duckdb
def test_repeated_critical_increment_batches_are_counted_separately(tmp_path):
    connector, store, latest = _setup(tmp_path)
    next_id = 100_000
    for index, row_count in enumerate([990, 1010, 1000, 1020, 980], start=1):
        _append(connector, next_id, row_count, latest + timedelta(seconds=index), 0)
        next_id += row_count
        profile_and_detect(connector, store, "orders")

    _append(connector, next_id, 500, latest + timedelta(seconds=6), 0)
    first_anomalies, _ = profile_and_detect(connector, store, "orders")
    assert any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in first_anomalies
    )
    assert len(_increment_history(store)) == 5

    _append(connector, next_id + 500, 500, latest + timedelta(seconds=7), 0)
    second_anomalies, _ = profile_and_detect(connector, store, "orders")

    assert any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in second_anomalies
    )


@requires_duckdb
def test_critical_increment_repeats_until_a_later_batch_recovers(tmp_path):
    connector, store, latest = _setup(tmp_path)
    next_id = 100_000
    for index, row_count in enumerate([990, 1010, 1000, 1020, 980], start=1):
        _append(connector, next_id, row_count, latest + timedelta(seconds=index), 0)
        next_id += row_count
        profile_and_detect(connector, store, "orders")

    _append(connector, next_id, 500, latest + timedelta(seconds=6), 0)
    next_id += 500
    first_anomalies, _ = profile_and_detect(connector, store, "orders")
    retry_anomalies, _ = profile_and_detect(connector, store, "orders")

    assert len(_increment_history(store)) == 5
    for anomalies in (first_anomalies, retry_anomalies):
        assert any(
            anomaly["type"] == VOLUME_DROP
            and anomaly["severity"] == Severity.CRITICAL
            and anomaly["current"] == 500
            for anomaly in anomalies
        )

    _append(connector, next_id, 500, latest + timedelta(seconds=7), 0)
    next_id += 500
    second_batch_anomalies, _ = profile_and_detect(connector, store, "orders")
    unchanged_retry_anomalies, _ = profile_and_detect(connector, store, "orders")
    assert any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in second_batch_anomalies
    )
    assert any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in unchanged_retry_anomalies
    )

    _append(connector, next_id, 1000, latest + timedelta(seconds=8), 0)
    recovered_anomalies, _ = profile_and_detect(connector, store, "orders")
    unchanged_after_recovery, _ = profile_and_detect(connector, store, "orders")

    assert not any(
        anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in recovered_anomalies + unchanged_after_recovery
    )
    assert len(_increment_history(store)) == 6


@requires_duckdb
def test_increment_null_rate_detects_new_nulls_hidden_by_cumulative_profile(tmp_path):
    connector, store, latest = _setup(tmp_path)

    null_counts = [40, 50, 60, 45, 55]
    next_id = 100_000
    for index, null_count in enumerate(null_counts):
        _append(connector, next_id, 1000, latest + timedelta(seconds=index + 1), null_count)
        next_id += 1000
        profile_and_detect(connector, store, "orders")

    before = store.get_latest_profile("orders", "distribution:reading")
    _append(connector, next_id, 1000, latest + timedelta(seconds=6), 450)
    anomalies, _ = profile_and_detect(connector, store, "orders")
    whole_null_count = connector._conn.execute(
        "SELECT COUNT(*) - COUNT(reading) FROM orders"
    ).fetchone()[0]
    whole_table_rate = whole_null_count / connector.get_row_count("orders")

    assert before["null_rate"] < 0.05
    assert abs(whole_table_rate - before["null_rate"]) < 0.01
    assert any(
        anomaly["type"] == NULL_RATE_CHANGE
        and anomaly.get("column") == "reading"
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly.get("current") == 0.45
        for anomaly in anomalies
    )


@requires_duckdb
def test_increment_mean_shift_is_visible_when_cumulative_mean_is_stable(tmp_path):
    connector, store, latest = _setup(tmp_path, reading_value=10.0)

    values = [9.8, 10.2, 9.9, 10.1, 10.0]
    next_id = 100_000
    for index, value in enumerate(values):
        _append(
            connector,
            next_id,
            1000,
            latest + timedelta(seconds=index + 1),
            40,
            value,
        )
        next_id += 1000
        profile_and_detect(connector, store, "orders")

    before = store.get_latest_profile("orders", "distribution:reading")
    _append(connector, next_id, 1000, latest + timedelta(seconds=6), 40, 20.0)
    anomalies, _ = profile_and_detect(connector, store, "orders")
    full_mean = connector._conn.execute("SELECT AVG(reading) FROM orders").fetchone()[0]

    assert abs(full_mean - before["mean"]) / before["mean"] < 0.01
    assert any(
        anomaly["type"] == DISTRIBUTION_SHIFT
        and anomaly.get("column") == "reading"
        and anomaly.get("current") == 20.0
        for anomaly in anomalies
    )


@requires_duckdb
def test_first_freshness_read_skips_increment_scan_until_baseline_exists(tmp_path):
    connector, store, _ = _setup(tmp_path, save_baseline=False)
    calls = []
    original = connector.get_table_stats

    def get_table_stats(table, columns, **kwargs):
        calls.append(kwargs)
        return original(table, columns, **kwargs)

    connector.get_table_stats = get_table_stats
    profile_and_detect(connector, store, "orders")

    assert calls and all(not call for call in calls)
    assert store.get_latest_profile("orders", "increment") is None


@requires_duckdb
def test_zero_new_rows_do_not_create_an_increment_profile_or_stall_finding(tmp_path):
    connector, store, _ = _setup(tmp_path)

    anomalies, _ = profile_and_detect(connector, store, "orders")

    assert store.get_latest_profile("orders", "increment") is None
    assert not any(anomaly["type"] == TABLE_EMPTY for anomaly in anomalies)


@requires_duckdb
def test_increment_history_is_not_compared_across_freshness_columns(tmp_path):
    connector, store, latest = _setup(tmp_path)
    for count in [9990, 10000, 10010, 10020, 10030]:
        store.save_profile(
            "orders",
            "increment",
            {"row_count": count, "freshness_column": "loaded_at", "columns": {}},
        )

    _append(connector, 100_000, 1000, latest + timedelta(seconds=1), 0)
    first_anomalies, _ = profile_and_detect(connector, store, "orders")
    assert not any(
        anomaly["type"] == VOLUME_DROP and anomaly.get("current") == 1000
        for anomaly in first_anomalies
    )
    assert store.get_latest_profile("orders", "increment")["freshness_column"] == "updated_at"

    _append(connector, 101_000, 900, latest + timedelta(seconds=2), 0)
    second_anomalies, _ = profile_and_detect(connector, store, "orders")

    assert not any(
        anomaly["type"] == VOLUME_DROP and anomaly.get("current") == 900
        for anomaly in second_anomalies
    )


@requires_duckdb
def test_increment_tracking_runs_when_metadata_is_the_normal_freshness_source(tmp_path):
    connector, store, latest = _setup(tmp_path, save_baseline=False)
    connector.METADATA_IS_LAST_WRITE = True
    connector.get_last_modified = lambda _table: datetime.now(timezone.utc)

    profile_and_detect(connector, store, "orders")
    freshness = store.get_latest_profile("orders", "freshness")
    assert freshness[FRESHNESS_SOURCE] == SOURCE_METADATA
    assert store.get_latest_profile(
        "orders", f"{INCREMENT_WATERMARK_PROFILE_PREFIX}updated_at"
    ) is not None

    _append(connector, 100_000, 100, latest + timedelta(seconds=1), 0)
    profile_and_detect(connector, store, "orders")

    assert store.get_latest_profile("orders", "increment")["row_count"] == 100


@requires_duckdb
def test_increment_query_watermark_covers_rows_arriving_between_freshness_and_aggregate_reads(
    tmp_path,
):
    connector, store, latest = _setup(tmp_path)
    original = connector.get_table_stats
    inserted_between_reads = False

    def insert_before_aggregate(table, columns, **kwargs):
        nonlocal inserted_between_reads
        if kwargs.get("freshness_column") and not inserted_between_reads:
            _append(connector, 100_005, 5, latest + timedelta(seconds=2), 0)
            inserted_between_reads = True
        return original(table, columns, **kwargs)

    connector.get_table_stats = insert_before_aggregate
    _append(connector, 100_000, 5, latest + timedelta(seconds=1), 0)
    profile_and_detect(connector, store, "orders")

    assert inserted_between_reads
    first_increment = store.get_latest_profile("orders", "increment")
    first_watermark = store.get_latest_profile(
        "orders", f"{INCREMENT_WATERMARK_PROFILE_PREFIX}updated_at"
    )
    assert first_increment["row_count"] == 10
    assert first_watermark["last_modified"] == (
        latest + timedelta(seconds=2)
    ).replace(tzinfo=timezone.utc).isoformat()

    connector.get_table_stats = original
    _append(connector, 100_010, 9, latest + timedelta(seconds=3), 0)
    profile_and_detect(connector, store, "orders")

    assert store.get_latest_profile("orders", "increment")["row_count"] == 9


def test_increment_and_watermark_profiles_save_or_rollback_together(tmp_path):
    store = ProfileStore(tmp_path / "atomic-profiles.db")
    watermark_type = f"{INCREMENT_WATERMARK_PROFILE_PREFIX}updated_at"
    first_watermark = {
        FRESHNESS_COLUMN: "updated_at",
        LAST_MODIFIED: "2026-12-10T00:00:00+00:00",
    }
    first_reading = TableReading(
        volume={"row_count": 100},
        schema={"version": 1},
        freshness={},
        increment={"row_count": 5, FRESHNESS_COLUMN: "updated_at", "columns": {}},
        increment_watermarks={"updated_at": first_watermark},
    )

    save_reading(store, "orders", first_reading)
    assert store.get_latest_profile("orders", "increment")["row_count"] == 5
    assert store.get_latest_profile("orders", watermark_type) == first_watermark

    invalid_watermark = {object(): "invalid JSON object key"}
    second_reading = TableReading(
        volume={"row_count": 200},
        schema={"version": 2},
        freshness={"last_modified": "newer"},
        increment={"row_count": 9, FRESHNESS_COLUMN: "updated_at", "columns": {}},
        increment_watermarks={"updated_at": invalid_watermark},
    )
    with pytest.raises(TypeError, match="keys must be str"):
        save_reading(store, "orders", second_reading)

    assert store.get_latest_profile("orders", "volume")["row_count"] == 100
    assert store.get_latest_profile("orders", "schema") == {"version": 1}
    assert store.get_latest_profile("orders", "increment")["row_count"] == 5
    assert store.get_latest_profile("orders", watermark_type) == first_watermark
    store.close()


@requires_duckdb
def test_table_without_freshness_column_keeps_existing_profile_path(tmp_path):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    connector._conn = duckdb.connect(str(tmp_path / "plain.duckdb"))
    connector._conn.execute("CREATE TABLE plain AS SELECT i AS id FROM range(10) t(i)")
    store = ProfileStore(tmp_path / "plain-profiles.db")
    calls = []
    original = connector.get_table_stats

    def get_table_stats(table, columns, **kwargs):
        calls.append(kwargs)
        return original(table, columns, **kwargs)

    connector.get_table_stats = get_table_stats
    profile_and_detect(connector, store, "plain")

    assert calls == [{}]
    assert store.get_latest_profile("plain", "increment") is None
