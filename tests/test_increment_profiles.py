"""Regression coverage for append-only increment profiles (#155)."""

from __future__ import annotations

import importlib.util
from datetime import date, datetime, timedelta, timezone
from random import Random

import pytest

from scherlok.detector.adaptive import ADAPTIVE_HISTORY_LIMIT, WEEKDAY_HISTORY_LIMIT
from scherlok.detector.anomaly import detect_volume_anomalies
from scherlok.detector.anomaly_types import (
    DISTRIBUTION_SHIFT,
    NULL_RATE_CHANGE,
    TABLE_EMPTY,
    VOLUME_DROP,
    VOLUME_SPIKE,
)
from scherlok.detector.fields import METRIC_INCREMENT_ROW_COUNT
from scherlok.detector.severity import Severity
from scherlok.profiler.freshness import (
    FRESHNESS_COLUMN,
    FRESHNESS_SOURCE,
    LAST_MODIFIED,
    SOURCE_METADATA,
    increment_column,
)
from scherlok.service import (
    CHECK_VOLUME,
    INCREMENT_WATERMARK_PROFILE_PREFIX,
    TableReading,
    _increment_anomalies,
    _normalize_increment_watermark,
    _valid_increment_watermark,
    inspect_table,
    profile_and_detect,
    save_reading,
    verify_tables,
)
from scherlok.store.sqlite import ProfileStore

requires_duckdb = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None, reason="duckdb not installed"
)


@requires_duckdb
@pytest.mark.parametrize("column_type", ["TIMESTAMP", "DATE"])
@pytest.mark.parametrize("future_before_seed", [True, False])
def test_future_rows_do_not_block_increment_profiles(tmp_path, column_type, future_before_seed):
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect()
    connector._conn.execute(f"CREATE TABLE events (loaded_at {column_type}, reading DOUBLE)")
    today = datetime.now(timezone.utc).date()
    initial = today - timedelta(days=3)
    first = today - timedelta(days=2)
    second = today - timedelta(days=1)
    future = today + timedelta(days=365)
    connector._conn.execute("INSERT INTO events VALUES (?, 1)", [initial])
    if future_before_seed:
        connector._conn.execute("INSERT INTO events VALUES (?, 99)", [future])
    store = ProfileStore(tmp_path / "profiles.db")
    profile_and_detect(connector, store, "events")
    cursor_type = f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
    assert store.get_latest_profile("events", cursor_type) is not None
    if not future_before_seed:
        connector._conn.execute("INSERT INTO events VALUES (?, 99)", [future])
    for loaded_at, reading in [(first, 2), (second, 3)]:
        connector._conn.execute("INSERT INTO events VALUES (?, ?)", [loaded_at, reading])
        profile_and_detect(connector, store, "events")
        increment = store.get_latest_profile("events", "increment")
        assert increment["row_count"] == 1
        assert increment["columns"]["reading"]["mean"] == reading
        cursor = store.get_latest_profile("events", cursor_type)[LAST_MODIFIED]
        assert str(cursor)[:10] == loaded_at.isoformat()
    assert store.get_latest_profile("events", "volume")["row_count"] == 4
    connector.close()


def test_increment_column_prefers_insert_time_over_update_time():
    assert increment_column(
        [
            {"name": "updated_at", "type": "timestamp"},
            {"name": "loaded_at", "type": "timestamp"},
        ]
    ) == "loaded_at"


def test_increment_watermark_rejects_future_values_and_keeps_native_precision():
    future = datetime.now(timezone.utc) + timedelta(minutes=6)
    nanosecond_value = "2026-12-10 12:00:00.123456789 +00:00"
    nanosecond_future = future.strftime("%Y-%m-%d %H:%M:%S.%f") + "789 +00:00"

    until = future - timedelta(minutes=1)
    assert _valid_increment_watermark(future, "orders", "loaded_at", "timestamp", until) is None
    assert (
        _valid_increment_watermark(nanosecond_future, "orders", "loaded_at", "TIMESTAMP_NS", until)
        is None
    )
    assert _normalize_increment_watermark("2026-12-10", "date") == date(2026, 12, 10)
    assert (
        _normalize_increment_watermark("2026-12-10T00:00:00+00:00", "date")
        == date(2026, 12, 10)
    )
    assert _normalize_increment_watermark(nanosecond_value, "TIMESTAMP_TZ(9)") == nanosecond_value


@pytest.mark.parametrize("offset", ["+00:00", "-05:30"])
def test_zoned_nanosecond_watermark_keeps_precision_and_accepts_legacy_spacing(offset):
    cursor = f"2026-12-10 12:00:00.123456789{offset}"
    legacy_cursor = f"2026-12-10 12:00:00.123456789 {offset}"

    until = datetime(2099, 1, 1, tzinfo=timezone.utc)
    assert (
        _valid_increment_watermark(cursor, "orders", "loaded_at", "TIMESTAMP_TZ(9)", until)
        == cursor
    )
    assert (
        _valid_increment_watermark(legacy_cursor, "orders", "loaded_at", "TIMESTAMP_TZ(9)", until)
        == legacy_cursor
    )


@requires_duckdb
def test_profile_and_detect_seeds_nanosecond_increment_watermark(tmp_path):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    connector._conn = duckdb.connect(str(tmp_path / "nanosecond.duckdb"))
    connector._conn.execute(
        "CREATE TABLE events (loaded_at TIMESTAMP_NS, reading DOUBLE)"
    )
    connector._conn.execute(
        "INSERT INTO events VALUES "
        "('2026-12-10 12:00:00.123456789', 1.0), "
        "('2026-12-10 12:00:00.123456790', 2.0)"
    )
    store = ProfileStore(tmp_path / "nanosecond-profiles.db")

    profile_and_detect(connector, store, "events")

    watermark = store.get_latest_profile(
        "events", f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
    )
    assert watermark is not None
    assert watermark[LAST_MODIFIED] == "2026-12-10 12:00:00.12345679"


def _setup(tmp_path, *, save_baseline=True, reading_value=1.0):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    db = tmp_path / "warehouse.duckdb"
    connector = DuckDBConnector("duckdb:///:memory:")
    connector._conn = duckdb.connect(str(db))
    start = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=2)
    connector._conn.execute(
        "CREATE TABLE orders AS "
        "SELECT i AS id, ? + i * INTERVAL '1 second' AS updated_at, "
        "? + i * INTERVAL '1 second' AS loaded_at, "
        "CASE WHEN i % 25 = 0 THEN NULL ELSE ? END AS reading "
        "FROM range(100000) t(i)",
        [start, start, reading_value],
    )
    store = ProfileStore(tmp_path / "profiles.db")
    if save_baseline:
        profile_and_detect(connector, store, "orders")
    latest = start + timedelta(seconds=99_999)
    return connector, store, latest


def _append(connector, start_id, row_count, loaded_at, null_count, reading_value=1.0):
    connector._conn.execute(
        "INSERT INTO orders (id, updated_at, loaded_at, reading) "
        "SELECT i, ?, ?, CASE WHEN i - ? < ? THEN NULL ELSE ? END "
        "FROM range(?, ?) t(i)",
        [
            loaded_at,
            loaded_at,
            start_id,
            null_count,
            reading_value,
            start_id,
            start_id + row_count,
        ],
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
def test_critical_increment_is_reported_once_for_each_batch(tmp_path):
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
    assert any(
        anomaly["metric"] == METRIC_INCREMENT_ROW_COUNT
        and anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in first_anomalies
    )
    assert not any(
        anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT for anomaly in retry_anomalies
    )

    _append(connector, next_id, 500, latest + timedelta(seconds=7), 0)
    next_id += 500
    second_batch_anomalies, _ = profile_and_detect(connector, store, "orders")
    unchanged_retry_anomalies, _ = profile_and_detect(connector, store, "orders")
    assert any(
        anomaly["metric"] == METRIC_INCREMENT_ROW_COUNT
        and anomaly["type"] == VOLUME_DROP
        and anomaly["severity"] == Severity.CRITICAL
        and anomaly["current"] == 500
        for anomaly in second_batch_anomalies
    )
    assert not any(
        anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT
        for anomaly in unchanged_retry_anomalies
    )

    _append(connector, next_id, 1000, latest + timedelta(seconds=8), 0)
    recovered_anomalies, _ = profile_and_detect(connector, store, "orders")
    unchanged_after_recovery, _ = profile_and_detect(connector, store, "orders")

    assert not any(
        anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT
        for anomaly in recovered_anomalies + unchanged_after_recovery
    )
    assert len(_increment_history(store)) == 6


def test_increment_severity_is_capped_until_history_is_usable_and_for_update_time():
    current = {"row_count": 100, "columns": {}}
    stored = {"row_count": 1000, "columns": {}}
    history = [{"row_count": count, "columns": {}} for count in (900, 950, 1000, 1050, 1100)]

    limited_history = _increment_anomalies("orders", current, stored, history[:2])
    update_cursor = _increment_anomalies(
        "orders", current, stored, history, update_timestamp=True
    )

    assert limited_history[0]["metric"] == METRIC_INCREMENT_ROW_COUNT
    assert limited_history[0]["severity"] == Severity.WARNING
    assert "limited increment history" in limited_history[0]["message"]
    assert update_cursor[0]["severity"] == Severity.WARNING
    assert "Update-time increment:" in update_cursor[0]["message"]
    assert "update-time cursor" in update_cursor[0]["message"]


def test_small_increment_does_not_trigger_column_rate_findings():
    reading = {"row_count": 2, "columns": {"reading": {"null_rate": 0.5, "mean": 1.0}}}
    baseline = {"row_count": 100, "columns": {"reading": {"null_rate": 0.05, "mean": 1.0}}}
    history = [
        {"row_count": 100, "columns": {"reading": {"null_rate": 0.05, "mean": 1.0}}}
        for _ in range(5)
    ]

    anomalies = _increment_anomalies("orders", reading, baseline, history)

    assert all(anomaly["metric"] != "increment_null_rate" for anomaly in anomalies)
    assert all(anomaly["metric"] != "increment_mean" for anomaly in anomalies)


@requires_duckdb
def test_accepting_a_critical_increment_does_not_save_a_pending_finding(tmp_path):
    from scherlok.approvals import ProposedBaseline, accept_baseline

    connector, store, latest = _setup(tmp_path)
    next_id = 100_000
    for index, row_count in enumerate([990, 1010, 1000, 1020, 980], start=1):
        _append(connector, next_id, row_count, latest + timedelta(seconds=index), 0)
        next_id += row_count
        profile_and_detect(connector, store, "orders")

    _append(connector, next_id, 100, latest + timedelta(seconds=6), 0)
    anomalies, reading = inspect_table(connector, store, "orders")
    assert any(
        anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT
        and anomaly["severity"] == Severity.CRITICAL
        for anomaly in anomalies
    )
    assert all(
        not profile_type.startswith("increment_pending:")
        for profile_type, _profile in reading.profiles()
    )

    proposal = ProposedBaseline("orders", reading, anomalies, before=None)
    accept_baseline(
        store,
        proposal,
        proposal.approval(scope=None, approved_by="test", reason="accept increment"),
    )

    assert store.get_latest_profile("orders", "increment")["row_count"] == 100
    assert store.get_latest_profile("orders", "increment_pending:updated_at") is None

    _append(connector, next_id + 100, 100, latest + timedelta(seconds=7), 0)
    following, _ = inspect_table(connector, store, "orders")
    assert not any(a.get("metric") == METRIC_INCREMENT_ROW_COUNT for a in following)


@requires_duckdb
def test_accepted_catch_up_load_warns_only_on_the_first_normal_increment(tmp_path):
    from scherlok.approvals import accept_baseline, propose_baseline

    connector, store, latest = _setup(tmp_path)
    next_id = 100_000
    for index, rows in enumerate([990, 1010, 1000, 1020, 980], start=1):
        _append(connector, next_id, rows, latest + timedelta(seconds=index), 0)
        next_id += rows
        profile_and_detect(connector, store, "orders")

    usual = 1000
    catch_up = 50 * usual
    _append(connector, next_id, catch_up, latest + timedelta(seconds=6), 0)
    proposal = propose_baseline(connector, store, "orders")
    approval = proposal.approval(scope=store.scope, approved_by="test", reason="catch-up load")
    accept_baseline(store, proposal, approval)

    next_id += catch_up
    _append(connector, next_id, usual, latest + timedelta(seconds=7), 0)
    first, _ = profile_and_detect(connector, store, "orders")
    [drop] = [a for a in first if a.get("metric") == METRIC_INCREMENT_ROW_COUNT]
    assert drop["baseline"] == catch_up
    assert drop["current"] == usual
    assert drop["severity"] == Severity.WARNING

    _append(connector, next_id + usual, usual, latest + timedelta(seconds=8), 0)
    second, _ = profile_and_detect(connector, store, "orders")
    assert second == []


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
def test_locked_profile_run_skips_increment_scan_and_keeps_saved_cursor(tmp_path):
    connector, store, latest = _setup(tmp_path)
    watermark_type = f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
    before = store.get_latest_profile("orders", watermark_type)
    calls = []
    original = connector.get_table_stats

    def record_scan(table, columns, **kwargs):
        if kwargs.get("freshness_column"):
            calls.append(True)
        return original(table, columns, **kwargs)

    connector.get_table_stats = record_scan
    _append(connector, 100_000, 100, latest + timedelta(seconds=1), 0)

    profile_and_detect(connector, store, "orders", persist=False)

    assert calls == []
    assert store.get_latest_profile("orders", watermark_type) == before


@requires_duckdb
def test_verify_ignoring_volume_skips_increment_scan(tmp_path):
    connector, store, latest = _setup(tmp_path)
    calls = []
    original = connector.get_table_stats

    def record_scan(table, columns, **kwargs):
        if kwargs.get("freshness_column"):
            calls.append(True)
        return original(table, columns, **kwargs)

    connector.get_table_stats = record_scan
    _append(connector, 100_000, 100, latest + timedelta(seconds=1), 0)

    result = verify_tables(connector, store, ["orders"], ignore=[CHECK_VOLUME])

    assert result.ignored == [CHECK_VOLUME]
    assert calls == []


@requires_duckdb
def test_increment_query_error_isolated_without_advancing_watermark(tmp_path, caplog):
    connector, store, latest = _setup(tmp_path)
    watermark_type = f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
    before = store.get_latest_profile("orders", watermark_type)

    original = connector.get_table_stats

    def fail_scan(table, columns, **kwargs):
        if kwargs.get("freshness_column"):
            raise RuntimeError("wide aggregate failed")
        return original(table, columns, **kwargs)

    connector.get_table_stats = fail_scan
    _append(connector, 100_000, 100, latest + timedelta(seconds=1), 0)

    anomalies, reading = inspect_table(connector, store, "orders")

    assert not anomalies
    assert reading.increment is None
    assert store.get_latest_profile("orders", watermark_type) == before
    assert "Skipping increment profile for orders.loaded_at" in caplog.text
    assert "wide aggregate failed" in caplog.text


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
            {"row_count": count, "freshness_column": "updated_at", "columns": {}},
        )

    _append(connector, 100_000, 1000, latest + timedelta(seconds=1), 0)
    first_anomalies, _ = profile_and_detect(connector, store, "orders")
    assert not any(
        anomaly["type"] == VOLUME_DROP and anomaly.get("current") == 1000
        for anomaly in first_anomalies
    )
    assert store.get_latest_profile("orders", "increment")["freshness_column"] == "loaded_at"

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
        "orders", f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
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
        "orders", f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at"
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


def _daily_increment_history(
    *,
    weeks: int,
    weekday_base: int = 1000,
    weekend_drop: float = 0.0,
    start: datetime = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc),  # Monday
) -> list[dict]:
    """Generate newest-first daily increment history with deterministic jitter."""
    jitter = (-20, -10, 0, 10, 20, 0, -15, 15)
    profiles: list[dict] = []
    for week in range(weeks):
        offset = jitter[week % len(jitter)]
        for day in range(7):
            run_at = start + timedelta(days=week * 7 + day)
            base = (
                round(weekday_base * (1.0 - weekend_drop))
                if run_at.weekday() >= 5
                else weekday_base
            )
            profiles.append(
                {
                    "row_count": base + offset,
                    "freshness_column": "loaded_at",
                    "columns": {},
                    "_created_at": run_at.isoformat(),
                }
            )
    profiles.reverse()
    return profiles


@pytest.mark.parametrize("weekend_drop", [0.35, 0.60])
def test_weekly_pattern_increment_has_no_weekend_or_monday_alerts_after_five_weeks(
    weekend_drop,
):
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)  # Monday
    history: list[dict] = []
    jitter = (-20, -10, 0, 10, 20, -15, 15, -5)

    for day_index in range(8 * 7):
        run_at = start + timedelta(days=day_index)
        week = day_index // 7
        is_weekend = run_at.weekday() >= 5
        base = round(1000 * (1.0 - weekend_drop)) if is_weekend else 1000
        current = {"row_count": base + jitter[week], "columns": {}}
        if history:
            anomalies = _increment_anomalies(
                "payments", current, history[0], history, now=run_at
            )
            volume_anomalies = [
                a
                for a in anomalies
                if a.get("metric") == METRIC_INCREMENT_ROW_COUNT
                and a["type"] in {VOLUME_DROP, VOLUME_SPIKE}
            ]
            if week < 5:
                assert all(a["severity"] != Severity.CRITICAL for a in volume_anomalies)
            elif run_at.weekday() in {0, 5, 6}:
                assert volume_anomalies == []
        history.insert(0, {**current, "_created_at": run_at.isoformat()})


def test_increment_volume_finding_is_never_critical_before_five_weeks():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)  # Monday
    history = _daily_increment_history(weeks=4, weekend_drop=0.60, start=start)
    # Saturday in week 5 (only 4 prior Saturdays in history)
    saturday = start + timedelta(days=4 * 7 + 5)

    anomalies = _increment_anomalies(
        "payments",
        {"row_count": 100, "columns": {}},
        history[0],
        history,
        now=saturday,
    )
    [finding] = [a for a in anomalies if a.get("metric") == METRIC_INCREMENT_ROW_COUNT]
    assert finding["type"] == VOLUME_DROP
    assert finding["severity"] == Severity.WARNING


def test_weekday_drop_of_fifty_percent_is_critical_after_five_weeks():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)  # Monday
    history = _daily_increment_history(weeks=6, weekend_drop=0.60, start=start)
    # Tuesday in week 7 (6 prior Tuesdays around 1000)
    tuesday = start + timedelta(days=6 * 7 + 1)

    anomalies = _increment_anomalies(
        "payments",
        {"row_count": 500, "columns": {}},
        history[0],
        history,
        now=tuesday,
    )
    [finding] = [a for a in anomalies if a.get("metric") == METRIC_INCREMENT_ROW_COUNT]
    assert finding["type"] == VOLUME_DROP
    assert finding["severity"] == Severity.CRITICAL


def test_table_with_no_weekly_pattern_behaves_consistently_with_weekday_buckets():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    history = _daily_increment_history(weeks=6, weekend_drop=0.0, start=start)
    wednesday = start + timedelta(days=6 * 7 + 2)

    normal = _increment_anomalies(
        "events",
        {"row_count": 1005, "columns": {}},
        history[0],
        history,
        now=wednesday,
    )
    assert normal == []

    dropped = _increment_anomalies(
        "events",
        {"row_count": 400, "columns": {}},
        history[0],
        history,
        now=wednesday,
    )
    [finding] = [a for a in dropped if a.get("metric") == METRIC_INCREMENT_ROW_COUNT]
    assert finding["type"] == VOLUME_DROP
    assert finding["severity"] == Severity.CRITICAL


def test_whole_table_volume_detection_remains_unchanged():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    history = _daily_increment_history(weeks=2, weekend_drop=0.0, start=start)
    anomalies = detect_volume_anomalies(
        "payments",
        {"row_count": 400},
        history[0],
        history=history,
    )
    [finding] = anomalies
    assert finding["type"] == VOLUME_DROP
    assert finding["severity"] == Severity.CRITICAL


@requires_duckdb
def test_inspect_table_fetches_beyond_thirty_increment_profiles_for_weekday_buckets(
    tmp_path, monkeypatch
):
    import scherlok.service as service_module

    connector, store, latest = _setup(tmp_path)
    fixed_now = (latest.replace(tzinfo=timezone.utc) + timedelta(days=2)).replace(
        hour=12, minute=0, second=0, microsecond=0
    )

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now if tz is not None else fixed_now.replace(tzinfo=None)

    monkeypatch.setattr(service_module, "datetime", FrozenDatetime)

    today = fixed_now.replace(hour=9, minute=0, second=0, microsecond=0)
    today_weekday = today.weekday()
    # Seed 8 weeks (56 daily profiles > ADAPTIVE_HISTORY_LIMIT=30) where today's weekday
    # always loads ~400 rows and all other days load ~1000 rows.
    jitter = (-20, -10, -5, 0, 0, 5, 10, 20)
    for days_ago in range(8 * 7, 0, -1):
        ts = today - timedelta(days=days_ago)
        week_idx = (days_ago - 1) // 7
        base = 400 if ts.weekday() == today_weekday else 1000
        store.save_profile(
            "orders",
            "increment",
            {
                "row_count": base + jitter[week_idx],
                "freshness_column": "loaded_at",
                "columns": {},
            },
        )
        row_id = store._conn.execute("SELECT MAX(id) FROM profiles").fetchone()[0]
        store._conn.execute(
            "UPDATE profiles SET created_at = ? WHERE id = ?",
            (ts.isoformat(), row_id),
        )
        store._conn.commit()

    fetched = store.get_profile_history(
        "orders", "increment", days=None, limit=WEEKDAY_HISTORY_LIMIT
    )
    assert len(fetched) == 56

    # Normal load for today's weekday (~400) should produce zero increment volume alerts.
    _append(connector, 100_000, 400, latest + timedelta(seconds=1), 0)
    normal_anomalies, normal_reading = inspect_table(connector, store, "orders")
    assert normal_reading.increment is not None
    assert normal_reading.increment["row_count"] == 400
    assert not any(
        a.get("metric") == METRIC_INCREMENT_ROW_COUNT for a in normal_anomalies
    )

    # A 50% drop against today's weekday history (400 -> 200) must be CRITICAL.
    _append(connector, 100_400, 200, latest + timedelta(seconds=2), 0)
    # Advance watermark past the first batch so the second batch is measured on its own.
    store.save_profile(
        "orders",
        f"{INCREMENT_WATERMARK_PROFILE_PREFIX}loaded_at",
        {
            FRESHNESS_COLUMN: "loaded_at",
            LAST_MODIFIED: (latest + timedelta(seconds=1)).replace(tzinfo=timezone.utc).isoformat(),
        },
    )
    drop_anomalies, drop_reading = inspect_table(connector, store, "orders")
    assert drop_reading.increment is not None
    assert drop_reading.increment["row_count"] == 200
    [finding] = [a for a in drop_anomalies if a.get("metric") == METRIC_INCREMENT_ROW_COUNT]
    assert finding["type"] == VOLUME_DROP
    assert finding["severity"] == Severity.CRITICAL
    assert finding["current"] == 200


@requires_duckdb
def test_inspect_table_uses_run_time_for_weekday_bucket_at_2357_utc(tmp_path, monkeypatch):
    import scherlok.service as service_module

    connector, store, latest = _setup(tmp_path)
    # 23:57 UTC: run_time + 5 min tolerance crosses into 00:02 UTC of the next weekday.
    run_time = (latest.replace(tzinfo=timezone.utc) + timedelta(days=2)).replace(
        hour=23, minute=57, second=0, microsecond=0
    )

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return run_time if tz is not None else run_time.replace(tzinfo=None)

    monkeypatch.setattr(service_module, "datetime", FrozenDatetime)

    # Seed 6 weeks where run_time's weekday loads ~400 rows and all other weekdays load ~1000.
    jitter = (-20, -10, 0, 10, 20, -5)
    for days_ago in range(6 * 7, 0, -1):
        ts = run_time - timedelta(days=days_ago)
        week_idx = (days_ago - 1) // 7
        base = 400 if ts.weekday() == run_time.weekday() else 1000
        store.save_profile(
            "orders",
            "increment",
            {
                "row_count": base + jitter[week_idx],
                "freshness_column": "loaded_at",
                "columns": {},
            },
        )
        row_id = store._conn.execute("SELECT MAX(id) FROM profiles").fetchone()[0]
        store._conn.execute(
            "UPDATE profiles SET created_at = ? WHERE id = ?",
            (ts.isoformat(), row_id),
        )
        store._conn.commit()

    _append(connector, 100_000, 400, latest + timedelta(seconds=1), 0)
    anomalies, reading = inspect_table(connector, store, "orders")

    assert reading.increment is not None
    assert reading.increment["row_count"] == 400
    assert not any(a.get("metric") == METRIC_INCREMENT_ROW_COUNT for a in anomalies)


def test_seeded_random_no_weekly_pattern_matches_full_history_noise():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    weekday_aware = {Severity.INFO: 0, Severity.WARNING: 0, Severity.CRITICAL: 0}
    full_history = {Severity.INFO: 0, Severity.WARNING: 0, Severity.CRITICAL: 0}

    for seed in range(10):
        rng = Random(seed)
        history: list[dict] = []
        for day in range(13 * 7):
            now = start + timedelta(days=day)
            count = max(1, round(1000 * (1.0 + rng.gauss(0, 0.05))))
            current = {"row_count": count, "columns": {}}
            if history and day // 7 >= 5:
                for anomaly in _increment_anomalies(
                    "events", current, history[0], history, now=now
                ):
                    if anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT:
                        weekday_aware[anomaly["severity"]] += 1
                for anomaly in detect_volume_anomalies(
                    "events", current, history[0], history=history[:ADAPTIVE_HISTORY_LIMIT]
                ):
                    full_history[anomaly["severity"]] += 1
            history.insert(0, {**current, "_created_at": now.isoformat()})

    assert weekday_aware == full_history
    assert weekday_aware[Severity.WARNING] == 0
    assert weekday_aware[Severity.CRITICAL] == 0


def test_seeded_random_weekends_thirty_five_percent_smaller_suppresses_routine_warnings():
    start = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    weekday_aware = {Severity.INFO: 0, Severity.WARNING: 0, Severity.CRITICAL: 0}
    full_history = {Severity.INFO: 0, Severity.WARNING: 0, Severity.CRITICAL: 0}

    for seed in range(10):
        rng = Random(seed)
        history: list[dict] = []
        for day in range(13 * 7):
            now = start + timedelta(days=day)
            base = 650 if now.weekday() >= 5 else 1000
            count = max(1, round(base * (1.0 + rng.gauss(0, 0.05))))
            current = {"row_count": count, "columns": {}}
            if history and day // 7 >= 5:
                for anomaly in _increment_anomalies(
                    "payments", current, history[0], history, now=now
                ):
                    if anomaly.get("metric") == METRIC_INCREMENT_ROW_COUNT:
                        weekday_aware[anomaly["severity"]] += 1
                for anomaly in detect_volume_anomalies(
                    "payments", current, history[0], history=history[:ADAPTIVE_HISTORY_LIMIT]
                ):
                    full_history[anomaly["severity"]] += 1
            history.insert(0, {**current, "_created_at": now.isoformat()})

    assert full_history[Severity.WARNING] > 100
    assert weekday_aware[Severity.CRITICAL] == 0
    assert weekday_aware[Severity.WARNING] <= 2
    assert weekday_aware[Severity.INFO] <= 20
