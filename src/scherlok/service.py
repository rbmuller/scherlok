"""Core profile-and-detect orchestration, shared by the CLI and the MCP server.

This module is the single place that knows *how* to profile one table and
detect anomalies against the stored baseline. Both adapters — the Typer CLI
and the MCP server — call into here, so neither owns business logic the other
can't reach. Nothing in this module prints, formats, or knows about a
transport; it takes a connector + store and returns plain data.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import SplitResult, parse_qs, parse_qsl, quote, urlencode, urlsplit, urlunsplit

from scherlok.alerter.exitcode import FAIL_ON_CRITICAL, fails_gate, normalize_fail_on
from scherlok.connectors.base import (
    ROW_COUNT,
    STAT_MEAN,
    STAT_NULL_COUNT,
    BaseConnector,
    IncrementStats,
    _has_submicrosecond_precision,
    _increment_column_type,
)
from scherlok.connectors.databricks import CATALOG_PARAM, DATABRICKS_SCHEME, SCHEMA_PARAM
from scherlok.connectors.duckdb_url import SCHEMA_PATH_MARKER
from scherlok.connectors.motherduck import motherduck_path
from scherlok.connectors.postgres import DEFAULT_SCHEMA as POSTGRES_DEFAULT_SCHEMA
from scherlok.detector.adaptive import (
    ADAPTIVE_HISTORY_LIMIT,
    MIN_ADAPTIVE_SAMPLES,
    WEEKDAY_HISTORY_LIMIT,
    adaptive_baseline,
    profile_created_at,
    weekday_baseline_differs,
    weekday_history,
)
from scherlok.detector.anomaly import detect_volume_anomalies
from scherlok.detector.anomaly_types import FRESHNESS_CRITICAL, TABLE_EMPTY
from scherlok.detector.cardinality import detect_cardinality_anomalies
from scherlok.detector.distribution_shift import detect_distribution_shift
from scherlok.detector.fields import (
    COLUMN,
    METRIC_INCREMENT_MEAN,
    METRIC_INCREMENT_NULL_RATE,
    METRIC_INCREMENT_ROW_COUNT,
    METRIC_MEAN,
    METRIC_NULL_RATE,
    METRIC_ROW_COUNT,
    anomaly_details,
)
from scherlok.detector.freshness import FRESHNESS_HISTORY_DAYS, detect_freshness_anomalies
from scherlok.detector.new_table import (
    detect_new_table_anomalies,
    escalate_new_table_anomalies,
)
from scherlok.detector.nullability import detect_nullability_anomalies
from scherlok.detector.schema_drift import detect_schema_drift
from scherlok.detector.severity import Severity
from scherlok.profiler.distribution import profile_distributions
from scherlok.profiler.freshness import (
    FRESHNESS_COLUMN,
    LAST_MODIFIED,
    as_utc_datetime,
    increment_column,
    is_increment_update_column,
    profile_freshness,
)
from scherlok.profiler.schema import profile_schema
from scherlok.profiler.volume import profile_volume
from scherlok.store.sqlite import (
    DISTRIBUTION_PROFILE_PREFIX,
    RUN_AGAINST_KEY,
    RUN_IGNORED_KEY,
    ProfileStore,
)

VOLUME_PROFILE = "volume"
INCREMENT_FUTURE_TOLERANCE = timedelta(minutes=5)
SCHEMA_PROFILE = "schema"
FRESHNESS_PROFILE = "freshness"
INCREMENT_PROFILE = "increment"
INCREMENT_WATERMARK_PROFILE_PREFIX = "increment_watermark:"
MIN_INCREMENT_COLUMN_SAMPLE_ROWS = 20
FRACTION_DIGITS_RE = re.compile(r"\.(\d+)")

# Checks `inspect_table` can leave out (#110).
CHECK_VOLUME = "volume"
CHECK_FRESHNESS = "freshness"
# What `verify --ignore` accepts. Ignoring volume is for a build on sampled
# data: row counts are not compared, and the column checks compare only what
# a sample can't explain (see `inspect_table`).
IGNORABLE_CHECKS = (CHECK_VOLUME,)
# Never compared by `verify --against`: a copy is updated when it is built,
# not on the schedule of the database it is compared with, so the two ages
# say nothing about each other.
AGAINST_SKIPPED_CHECKS = frozenset({CHECK_FRESHNESS})
# A table with rows in the baseline and none in a sample may be a broken
# build or a sample that missed a sparse table: reported, never CRITICAL.
SAMPLED_EMPTY_TABLE_SEVERITY = Severity.WARNING
AGAINST_EXAMPLE = "postgresql://db.example.com/shop"

# A reading with an anomaly of this severity never becomes the baseline (#116).
# Learning it would make the broken state the reference and silence the alert,
# so the alert repeats on every run until the data recovers.
BASELINE_BLOCKING_SEVERITY = Severity.CRITICAL
# Freshness is the exception: it compares a table's age with its age on the
# previous run, so keeping the old reading would report a table updated less
# often than it is watched (a weekly table watched daily) on every run, and
# block learning its other profiles meanwhile.
NON_BLOCKING_ANOMALY_TYPES = frozenset({FRESHNESS_CRITICAL})

ANOMALIES_KEY = "anomalies"
TABLES_VERIFIED_KEY = "tables_verified"
TABLES_WITHOUT_BASELINE_KEY = "tables_without_baseline"

REDACTED = "***"
# Query parameters whose value is a credential, matched as part of the
# lower-cased key: `password`, `sslpassword`, `motherduck_token`, `api_key`.
SECRET_QUERY_KEY_PARTS = ("password", "passwd", "pwd", "token", "secret", "key")

# Spellings of one adapter that must share a scope.
SCOPE_SCHEME_POSTGRES = "postgresql"
SCOPE_SCHEME_ALIASES = {"postgres": SCOPE_SCHEME_POSTGRES}
# A port equal to the adapter's default is left out of the scope, so
# `host/db` and `host:5432/db` (as `scherlok dbt` writes it) are one database.
SCOPE_DEFAULT_PORTS = {SCOPE_SCHEME_POSTGRES: 5432, "mysql": 3306}

logger = logging.getLogger(__name__)


class UnknownTablesError(ValueError):
    """Raised when requested tables are not visible on the connection."""


class AgainstScopeError(ValueError):
    """Raised when `verify --against` names the database being verified, or one
    the store has no baseline for."""


@dataclass
class TableReading:
    """One table's current profiles, collected before any of them is saved."""

    volume: dict
    schema: dict
    freshness: dict
    distributions: dict[str, dict] = field(default_factory=dict)
    increment: dict | None = None
    increment_watermarks: dict[str, dict] = field(default_factory=dict)

    def increment_watermark_profiles(self) -> list[tuple[str, dict]]:
        """Return only the per-column cursors used to keep append batches separate."""
        return [
            (f"{INCREMENT_WATERMARK_PROFILE_PREFIX}{column}", profile)
            for column, profile in self.increment_watermarks.items()
        ]

    def profiles(self) -> list[tuple[str, dict]]:
        """``(profile_type, data)`` pairs, in the order a run saves them."""
        profiles = [
            *(
                (f"{DISTRIBUTION_PROFILE_PREFIX}{column}", profile)
                for column, profile in self.distributions.items()
            ),
            (VOLUME_PROFILE, self.volume),
            (SCHEMA_PROFILE, self.schema),
            (FRESHNESS_PROFILE, self.freshness),
        ]
        if self.increment is not None:
            profiles.append((INCREMENT_PROFILE, self.increment))
        profiles.extend(self.increment_watermark_profiles())
        return profiles


def blocks_baseline(anomalies: list[dict]) -> bool:
    """True when a reading with these anomalies must not become the baseline (#116)."""
    return any(
        anomaly.get("severity") == BASELINE_BLOCKING_SEVERITY
        and anomaly.get("type") not in NON_BLOCKING_ANOMALY_TYPES
        for anomaly in anomalies
    )


def save_reading(store: ProfileStore, table: str, reading: TableReading) -> None:
    """Save every profile of ``reading`` atomically as the baseline of ``table``."""
    store.save_profiles(table, reading.profiles())


def profile_and_detect(
    connector: BaseConnector, store: ProfileStore, table: str, *, persist: bool = True
) -> tuple[list[dict], dict]:
    """Profile one table, detect anomalies against the stored baseline, save profiles.

    Returns ``(anomalies, current_volume)``. ``current_volume`` is returned
    separately because callers often want the row count inline (e.g. the CLI's
    dbt-style ✓/✗ line) without digging through the saved profile.

    The profiles saved on this run become the baseline for the next one,
    unless the run finds a CRITICAL anomaly on the table: then behavioral
    profiles are withheld, so the broken state never becomes the reference
    and the anomaly is reported again until the data recovers or the table is
    re-profiled (#116). On persisted runs, increment watermarks still advance:
    they are scan cursors, not behavioral baselines, and keeping them current
    preserves the boundary between consecutive loads. An increment finding
    describes the batch observed on that run and is not repeated after its
    cursor advances. WARNING and INFO findings are learned when the run is
    persisted.

    With ``persist=False`` nothing is saved: the current state is compared with
    the baseline and discarded. Increment scans are also skipped on these
    locked runs, so rows accumulate for the next unlocked run without repeatedly
    rechecking one growing batch. A gate needs this, because a saved failing run
    becomes the next baseline and a simple retry would then pass.
    """
    anomalies, reading = inspect_table(
        connector,
        store,
        table,
        skip_increments=not persist,
    )
    if persist:
        if blocks_baseline(anomalies):
            state_profiles = reading.increment_watermark_profiles()
            if state_profiles:
                store.save_profiles(table, state_profiles)
        else:
            save_reading(store, table, reading)
    return anomalies, reading.volume


def inspect_table(
    connector: BaseConnector,
    store: ProfileStore,
    table: str,
    *,
    skip: Collection[str] = frozenset(),
    skip_increments: bool = False,
) -> tuple[list[dict], TableReading]:
    """Profile one table and detect anomalies against its stored baseline. Saves nothing.

    Returns ``(anomalies, reading)``; ``save_reading`` makes the reading the
    baseline. The first time a table is seen there is no baseline to compare
    against, so only the new-table checks run (empty table, all-NULL column,
    duplicate key, constant column), on the profiles already collected.

    ``skip`` leaves checks out. ``CHECK_FRESHNESS`` skips the freshness
    comparison and its queries, so the reading holds no freshness profile;
    only `verify`, which saves nothing, skips checks. ``CHECK_VOLUME`` says
    the table may hold a sample of the baseline's rows, so only what a sample
    can't explain is compared: row counts are not, except that a table now
    empty is a WARNING; cardinality compares the distinct ratio of near-unique
    columns and gains in distinct values; NULL rates and means are compared
    with the latest baseline alone, since the spread learned from history is
    the full table's run-to-run variation, far tighter than a sample's.
    """
    anomalies: list[dict] = []
    sampled = CHECK_VOLUME in skip

    current_vol = profile_volume(connector, table)
    approved_at = store.latest_approval_time(table)
    volume_history = store.get_profile_history(
        table, VOLUME_PROFILE, days=None, limit=ADAPTIVE_HISTORY_LIMIT, since=approved_at
    )
    stored_vol = store.get_latest_profile(table, VOLUME_PROFILE)
    if stored_vol:
        anomalies.extend(
            _sampled_volume_anomalies(table, current_vol, stored_vol)
            if sampled
            else detect_volume_anomalies(table, current_vol, stored_vol, history=volume_history)
        )

    columns = connector.get_columns(table)
    current_sch = profile_schema(connector, table, columns)
    stored_sch = store.get_latest_profile(table, SCHEMA_PROFILE)
    if stored_sch:
        anomalies.extend(detect_schema_drift(table, current_sch, stored_sch))

    current_fresh: dict = {}
    stored_fresh: dict | None = None
    if CHECK_FRESHNESS not in skip:
        current_fresh = profile_freshness(
            connector, table, (current_sch or {}).get("columns")
        )
        stored_fresh = store.get_latest_profile(table, FRESHNESS_PROFILE)
        if stored_fresh:
            freshness_history = store.get_profile_history(
                table, FRESHNESS_PROFILE, days=FRESHNESS_HISTORY_DAYS
            )
            anomalies.extend(
                detect_freshness_anomalies(
                    table, current_fresh, stored_fresh, history=freshness_history
                )
            )

    current_increment: dict | None = None
    increment_watermarks: dict[str, dict] = {}
    increment_col = increment_column(columns)
    if (
        increment_col is not None
        and CHECK_FRESHNESS not in skip
        and not sampled
        and not skip_increments
    ):
        run_time = datetime.now(timezone.utc)
        until = run_time + INCREMENT_FUTURE_TOLERANCE
        data_type = _column_type(columns, increment_col)
        watermark_type = _increment_watermark_profile_type(increment_col)
        stored_watermark_profile = store.get_latest_profile(table, watermark_type)
        previous_watermark = _stored_increment_watermark(
            stored_watermark_profile,
            table,
            increment_col,
            data_type,
            until,
        )
        if previous_watermark is None:
            seeded_watermark = _seed_increment_watermark(
                connector,
                table,
                increment_col,
                data_type,
                until,
            )
            if seeded_watermark is not None:
                increment_watermarks[increment_col] = _increment_watermark_profile(
                    increment_col,
                    seeded_watermark,
                    data_type,
                )
        else:
            try:
                stats = connector.get_table_stats(
                    table,
                    columns,
                    freshness_column=increment_col,
                    after=previous_watermark,
                    until=until,
                )
                next_watermark = (
                    _valid_increment_watermark(
                        stats.watermark,
                        table,
                        increment_col,
                        data_type,
                        until,
                    )
                    if isinstance(stats, IncrementStats) and stats.row_count > 0
                    else None
                )
                if isinstance(stats, IncrementStats) and stats.row_count > 0 and next_watermark:
                    current_increment = _increment_profile(stats, increment_col)
                    stored_increment = store.get_latest_profile(table, INCREMENT_PROFILE)
                    if stored_increment is not None:
                        increment_history = store.get_profile_history(
                            table,
                            INCREMENT_PROFILE,
                            days=None,
                            limit=WEEKDAY_HISTORY_LIMIT,
                            since=approved_at,
                        )
                        matching_history = _matching_increment_history(
                            stored_increment,
                            increment_history,
                            increment_col,
                        )
                        if matching_history is not None:
                            anomalies.extend(
                                _increment_anomalies(
                                    table,
                                    current_increment,
                                    stored_increment,
                                    matching_history,
                                    update_timestamp=is_increment_update_column(increment_col),
                                    now=run_time,
                                )
                            )
                    increment_watermarks[increment_col] = _increment_watermark_profile(
                        increment_col,
                        next_watermark,
                        data_type,
                    )
            except Exception as error:
                current_increment = None
                logger.warning(
                    "Skipping increment profile for %s.%s after %s: %s",
                    table,
                    increment_col,
                    type(error).__name__,
                    _error_summary(error),
                )

    current_dists = profile_distributions(
        connector, table, columns, current_vol["row_count"]
    )
    for col in columns:
        col_name = col["name"]
        current_dist = current_dists[col_name]
        distribution_history = None
        if not sampled:
            distribution_history = store.get_profile_history(
                table,
                f"distribution:{col_name}",
                days=None,
                limit=ADAPTIVE_HISTORY_LIMIT,
                since=approved_at,
            )
        stored_dist = store.get_latest_profile(table, f"distribution:{col_name}")
        if stored_dist:
            anomalies.extend(
                detect_nullability_anomalies(
                    table, col_name, current_dist, stored_dist, history=distribution_history
                )
            )
            anomalies.extend(
                detect_distribution_shift(
                    table, col_name, current_dist, stored_dist, history=distribution_history
                )
            )
            anomalies.extend(
                detect_cardinality_anomalies(
                    table,
                    col_name,
                    current_dist,
                    stored_dist,
                    current_vol,
                    stored_vol,
                    history=distribution_history,
                    sampled=sampled,
                )
            )

    if stored_vol is None:
        anomalies.extend(
            detect_new_table_anomalies(table, current_vol, current_sch or {}, current_dists)
        )

    return anomalies, TableReading(
        volume=current_vol,
        schema=current_sch,
        freshness=current_fresh,
        distributions=current_dists,
        increment=current_increment,
        increment_watermarks=increment_watermarks,
    )


def _increment_watermark_profile_type(column: str) -> str:
    return f"{INCREMENT_WATERMARK_PROFILE_PREFIX}{column}"


def _stored_increment_watermark(
    profile: dict | None,
    table: str,
    freshness_column: str,
    data_type: object,
    until: datetime,
) -> date | datetime | str | None:
    """Return the saved watermark only for the matching load-time column."""
    if profile is None or profile.get(FRESHNESS_COLUMN) != freshness_column:
        return None
    return _valid_increment_watermark(
        profile.get(LAST_MODIFIED),
        table,
        freshness_column,
        data_type,
        until,
    )


def _seed_increment_watermark(
    connector: BaseConnector,
    table: str,
    freshness_column_name: str,
    data_type: object,
    until: datetime,
) -> date | datetime | str | None:
    """Establish a column-specific watermark without depending on metadata freshness."""
    try:
        latest = connector.get_latest_increment_timestamp(
            table, freshness_column_name, data_type, until
        )
    except Exception as error:
        logger.warning(
            "Skipping increment profile for %s.%s after %s: %s",
            table,
            freshness_column_name,
            type(error).__name__,
            _error_summary(error),
        )
        return None
    return _valid_increment_watermark(latest, table, freshness_column_name, data_type, until)


def _valid_increment_watermark(
    value: object,
    table: str,
    column: str,
    data_type: object,
    until: datetime,
) -> date | datetime | str | None:
    """Normalize a cursor and reject invalid or implausibly future timestamps."""
    normalized = _normalize_increment_watermark(value, data_type)
    moment = as_utc_datetime(value)
    if normalized is None or moment is None:
        return None
    if moment > until:
        logger.warning(
            "Skipping increment profile for %s.%s: watermark is more than five minutes "
            "in the future.",
            table,
            column,
        )
        return None
    return normalized


def _normalize_increment_watermark(
    value: object,
    data_type: object,
) -> date | datetime | str | None:
    normalized_type = str(data_type or "").strip().lower()
    if normalized_type == "date":
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return date.fromisoformat(value[:10])
            except ValueError:
                pass
    if (
        isinstance(value, str)
        and _has_submicrosecond_precision(data_type)
        and (match := FRACTION_DIGITS_RE.search(value))
        and len(match.group(1)) > 6
    ):
        return value
    return as_utc_datetime(value)


def _column_type(columns: list[dict], name: str) -> object:
    column = next((column for column in columns if column.get("name") == name), {})
    return _increment_column_type(column)


def _error_summary(error: Exception) -> str:
    """Keep an error reason useful without flooding logs with driver tracebacks."""
    message = str(error).splitlines()[0].strip()
    return message[:240] if message else "no driver message"


def _increment_watermark_profile(
    freshness_column_name: str,
    watermark: date | datetime | str,
    data_type: object,
) -> dict:
    if isinstance(watermark, str):
        last_modified = watermark
    elif str(data_type or "").strip().lower() == "date" and isinstance(watermark, date):
        last_modified = watermark.isoformat()
    else:
        moment = as_utc_datetime(watermark)
        last_modified = moment.isoformat() if moment is not None else None
    return {
        FRESHNESS_COLUMN: freshness_column_name,
        LAST_MODIFIED: last_modified,
    }


def _increment_profile(stats: IncrementStats, freshness_column: str) -> dict:
    """Keep only aggregate row counts, NULL counts/rates, and numeric means."""
    return {
        ROW_COUNT: stats.row_count,
        FRESHNESS_COLUMN: freshness_column,
        "columns": {
            name: {
                STAT_NULL_COUNT: values[STAT_NULL_COUNT],
                METRIC_NULL_RATE: round(values[STAT_NULL_COUNT] / stats.row_count, 4),
                STAT_MEAN: values[STAT_MEAN],
            }
            for name, values in stats.columns.items()
        },
    }


def _matching_increment_history(
    stored: dict,
    history: list[dict],
    freshness_column: str,
) -> list[dict] | None:
    """Return history only when its latest profile uses the current watermark column."""
    if stored.get(FRESHNESS_COLUMN) != freshness_column:
        return None
    return [
        profile
        for profile in history
        if profile.get(FRESHNESS_COLUMN) == freshness_column
    ]


def _increment_anomalies(
    table: str,
    current: dict,
    stored: dict,
    history: list[dict],
    *,
    update_timestamp: bool = False,
    now: datetime | None = None,
) -> list[dict]:
    """Compare per-load aggregates with their prior median/MAD history."""
    same_weekday = weekday_history(history, now=now)
    has_weekday_bucket = len(same_weekday) >= MIN_ADAPTIVE_SAMPLES
    use_weekday_bucket = has_weekday_bucket and weekday_baseline_differs(
        history, same_weekday, ROW_COUNT, now=now
    )
    if use_weekday_bucket:
        volume_history = same_weekday
        volume_stored = max(
            same_weekday,
            key=lambda profile: (
                profile_created_at(profile) or datetime.min.replace(tzinfo=timezone.utc)
            ),
        )
    else:
        volume_history = history
        volume_stored = stored

    raw_anomalies = detect_volume_anomalies(
        table,
        current,
        volume_stored,
        history=volume_history,
    )
    stored_columns = stored.get("columns", {})
    column_histories: dict[str, list[dict]] = {}
    if current.get(ROW_COUNT, 0) >= MIN_INCREMENT_COLUMN_SAMPLE_ROWS:
        for name, current_column in current.get("columns", {}).items():
            stored_column = stored_columns.get(name)
            if stored_column is None:
                continue
            column_history = [
                profile["columns"][name]
                for profile in history
                if name in profile.get("columns", {})
            ]
            column_histories[name] = column_history
            raw_anomalies.extend(
                detect_nullability_anomalies(
                    table,
                    name,
                    current_column,
                    stored_column,
                    history=column_history,
                )
            )
            raw_anomalies.extend(
                detect_distribution_shift(
                    table,
                    name,
                    current_column,
                    stored_column,
                    history=column_history,
                )
            )

    anomalies: list[dict] = []
    for anomaly in raw_anomalies:
        original_metric = anomaly.get("metric")
        if original_metric == METRIC_ROW_COUNT:
            metric = METRIC_INCREMENT_ROW_COUNT
            history_for_metric = volume_history
            history_key = ROW_COUNT
            require_weekday_bucket = True
            hint = (
                "The number of recently updated rows changed; check update activity and the run "
                "schedule."
                if update_timestamp
                else "The number of rows in this load changed; check the input window and "
                "ingestion job."
            )
        elif original_metric == METRIC_NULL_RATE:
            metric = METRIC_INCREMENT_NULL_RATE
            history_for_metric = column_histories.get(anomaly.get(COLUMN), [])
            history_key = METRIC_NULL_RATE
            require_weekday_bucket = False
            hint = (
                "The NULL rate among recently updated rows changed; check updates to this field."
                if update_timestamp
                else "The NULL rate in this load changed; check fields and joins in the incoming "
                "batch."
            )
        elif original_metric == METRIC_MEAN:
            metric = METRIC_INCREMENT_MEAN
            history_for_metric = column_histories.get(anomaly.get(COLUMN), [])
            history_key = STAT_MEAN
            require_weekday_bucket = False
            hint = "A numeric mean in this load changed; check source values and conversions."
            if update_timestamp:
                hint = "A numeric mean among recently updated rows changed; check update values."
        else:
            anomalies.append(anomaly)
            continue

        capped = (
            update_timestamp
            or (require_weekday_bucket and not has_weekday_bucket)
            or adaptive_baseline(history_for_metric, history_key) is None
        )
        increment_label = "Update-time" if update_timestamp else "New-row"
        adjusted = {
            **anomaly,
            "metric": metric,
            "hint": hint,
            "message": f"{increment_label} increment: {anomaly['message']}",
        }
        if capped and anomaly["severity"] == Severity.CRITICAL:
            adjusted["severity"] = Severity.WARNING
            reason = (
                "update-time cursor" if update_timestamp else "limited increment history"
            )
            adjusted["message"] += f" (severity capped at WARNING because of {reason})"
        anomalies.append(adjusted)
    return anomalies


def _sampled_volume_anomalies(table: str, current_vol: dict, stored_vol: dict) -> list[dict]:
    """The one volume finding a sample doesn't explain: a table now empty, as a WARNING."""
    return [
        {**anomaly, "severity": SAMPLED_EMPTY_TABLE_SEVERITY}
        for anomaly in detect_volume_anomalies(table, current_vol, stored_vol)
        if anomaly["type"] == TABLE_EMPTY
    ]


def has_baseline(store: ProfileStore, table: str) -> bool:
    """True when the store holds a profile to compare ``table`` against.

    Every profiling run saves a volume profile, so its presence marks a baseline.
    """
    return store.get_latest_profile(table, VOLUME_PROFILE) is not None


def select_tables(requested: list[str] | None, visible: list[str]) -> list[str]:
    """Resolve the requested table subset against what the connection can see.

    ``None`` or an empty list means every visible table. Unknown names raise
    rather than silently checking nothing, so the caller learns it asked for a
    table that isn't there. A name given twice is checked once.
    """
    if not requested:
        return visible
    visible_set = set(visible)
    missing = [t for t in requested if t not in visible_set]
    if missing:
        raise UnknownTablesError(f"Tables not found on this connection: {missing}")
    return list(dict.fromkeys(requested))


@dataclass
class VerificationResult:
    """Outcome of comparing tables with their stored baseline, with nothing saved.

    Plain data for the CLI (text or JSON) and the MCP server to render.
    ``tables_without_baseline`` are profiled but never counted as verified.
    ``against`` is the scope the baseline came from when it is not the
    connection's own, and ``ignored`` the checks left out.
    """

    fail_on: str
    tables_verified: list[str] = field(default_factory=list)
    tables_without_baseline: list[str] = field(default_factory=list)
    anomalies: list[dict] = field(default_factory=list)
    against: str | None = None
    ignored: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not fails_gate(self.anomalies, self.fail_on)

    @property
    def tables_checked(self) -> list[str]:
        """Every table the verification profiled, with or without a baseline."""
        return [*self.tables_verified, *self.tables_without_baseline]

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe form shared by `scherlok verify --output json` and MCP `verify`."""
        return {
            "passed": self.passed,
            "fail_on": self.fail_on,
            # Named as in the run record.
            RUN_AGAINST_KEY: self.against,
            RUN_IGNORED_KEY: list(self.ignored),
            TABLES_VERIFIED_KEY: list(self.tables_verified),
            TABLES_WITHOUT_BASELINE_KEY: list(self.tables_without_baseline),
            "anomaly_count": len(self.anomalies),
            **severity_counts(self.anomalies),
            ANOMALIES_KEY: [anomaly_to_dict(a) for a in self.anomalies],
        }


def verify_tables(
    connector: BaseConnector,
    store: ProfileStore,
    tables: list[str] | None = None,
    fail_on: str = FAIL_ON_CRITICAL,
    *,
    saved_tables: list[str] | None = None,
    against: str | None = None,
    ignore: Iterable[str] | None = None,
) -> VerificationResult:
    """Compare tables with their stored baseline and decide the gate. Saves nothing.

    ``tables`` limits the run to those names (unknown names raise
    ``UnknownTablesError``); without them the run covers ``saved_tables``,
    the ones `scherlok connect --table` saved, else every visible table. A
    table without a baseline still gets the new-table checks, but it is
    listed apart and never counted as verified. Naming it in ``tables`` says
    it was just built, so its WARNING new-table findings (empty table,
    all-NULL column, duplicate key) count as CRITICAL; a saved table is only
    monitored, so its findings keep their severity. Running this twice on
    the same data returns the same result.

    ``against`` is the scope of another database (see ``against_scope``) whose
    baseline the connection's tables are compared with, and ``store`` must
    then be ``open_baseline_store(..., against)``; freshness is not compared.
    It raises ``AgainstScopeError`` when the store has no baseline for that
    scope, so a mistyped scope can't pass with nothing verified, or when it
    is the connection's own. ``ignore`` names checks to leave out, from
    ``IGNORABLE_CHECKS`` (see ``inspect_table``).
    """
    result = VerificationResult(
        fail_on=normalize_fail_on(fail_on), against=against, ignored=normalize_ignore(ignore)
    )
    skip = set(result.ignored)
    if against is not None:
        _check_against(connector, store, against)
        skip |= AGAINST_SKIPPED_CHECKS
    for table in select_tables(tables or saved_tables, connector.list_tables()):
        if has_baseline(store, table):
            result.tables_verified.append(table)
        else:
            result.tables_without_baseline.append(table)
        anomalies, _ = inspect_table(connector, store, table, skip=skip)
        if tables:
            anomalies = escalate_new_table_anomalies(anomalies)
        result.anomalies.extend(anomalies)
    return result


def normalize_ignore(checks: Iterable[str] | None) -> list[str]:
    """The checks to leave out, lower-cased, sorted and named once.

    Raises ValueError on a name not in ``IGNORABLE_CHECKS``, before any work.
    """
    normalized = sorted({check.strip().lower() for check in checks or ()})
    unknown = [check for check in normalized if check not in IGNORABLE_CHECKS]
    if unknown:
        choices = " or ".join(f"'{check}'" for check in IGNORABLE_CHECKS)
        raise ValueError(f"Unknown check to ignore: {unknown}. Use {choices}.")
    return normalized


def against_scope(against: str) -> str:
    """The scope of the database whose baseline `verify --against` compares with.

    ``against`` is a scope (``connection_scope`` returns one unchanged) or a
    connection string, whose credentials are dropped. Raises ValueError when
    it names no database; the message never repeats the value, which may hold
    a password.
    """
    scope = connection_scope(against.strip())
    if not scope:
        raise ValueError(
            "The database to compare with must be a scope or a connection string, "
            f"such as {AGAINST_EXAMPLE}."
        )
    return scope


def open_baseline_store(connection_string: str | None, against: str | None = None) -> ProfileStore:
    """Open the store a verification reads its baseline from.

    By default, the connection's own scope plus the unscoped records older
    releases wrote. With ``against``, that scope's records alone: an unscoped
    record could have come from any database, the one being verified
    included, so it can't stand for the other one.
    """
    if against is None:
        return ProfileStore(scope=connection_scope(connection_string))
    return ProfileStore(scope=against, include_unscoped=False)


def _check_against(connector: BaseConnector, store: ProfileStore, against: str) -> None:
    """Refuse a comparison that would verify nothing, before any table is profiled."""
    if against == connection_scope(connector.connection_string):
        raise AgainstScopeError(
            f"{against} is the database being verified. Point the connection at the "
            "copy to check and compare it with the other database."
        )
    if not store.has_profiles():
        raise AgainstScopeError(
            f"No baseline for {against} in this store. Profile that database first "
            "(scherlok watch, ci or investigate with its connection and the same store), "
            "or pass its connection string so the scope is spelled the way runs save it."
        )


def redact_connection(connection_string: str) -> str:
    """Mask the credentials in a connection string for safe display.

    ``postgresql://alice:secret@host/db`` -> ``postgresql://alice:***@host/db``,
    and the value of a query parameter such as ``password`` or ``token`` is
    masked too. When an ``@`` follows the host, an unencoded ``/``, ``?`` or
    ``#`` in the password may have cut the host short, leaving part of the
    password after it, so everything up to the last ``@`` is masked. Returns
    the input unchanged when there's nothing to hide.
    """
    if not connection_string or "://" not in connection_string:
        return connection_string
    parts = urlsplit(connection_string)
    if _at_sign_after_host(parts):
        scheme, rest = connection_string.split("://", 1)
        return f"{scheme}://{REDACTED}@{rest.rsplit('@', 1)[1]}"
    netloc = parts.netloc
    if parts.password:
        host = parts.hostname or ""
        if parts.port:
            host = f"{host}:{parts.port}"
        userinfo = f"{parts.username}:{REDACTED}" if parts.username else REDACTED
        netloc = f"{userinfo}@{host}"
    query = _redact_query(parts.query)
    if netloc == parts.netloc and query == parts.query:
        return connection_string
    return urlunsplit((parts.scheme, netloc, parts.path, query, parts.fragment))


def _at_sign_after_host(parts: SplitResult) -> bool:
    """True when an ``@`` follows the host, so the parsed host can't be trusted."""
    return bool(parts.netloc) and any(
        "@" in piece for piece in (parts.path, parts.query, parts.fragment)
    )


def _redact_query(query: str) -> str:
    """Mask the values of credential parameters, keeping the others readable."""
    pairs = parse_qsl(query, keep_blank_values=True)
    if not any(_is_secret_query_key(key) for key, _ in pairs):
        return query
    masked = [(key, REDACTED if _is_secret_query_key(key) else value) for key, value in pairs]
    return urlencode(masked, safe="*")


def _is_secret_query_key(key: str) -> bool:
    lowered = key.lower()
    return any(part in lowered for part in SECRET_QUERY_KEY_PARTS)


def connection_scope(connection_string: str | None) -> str | None:
    """Name the database a connection points at, so its baselines stay apart.

    Built only from the adapter, host, port and path (database, schema,
    dataset or DuckDB file). The user, password, query string and fragment,
    where tokens and keys travel, are never copied. The adapter and host are
    lower-cased, ``postgres`` becomes ``postgresql`` and a default port is
    dropped, so spellings of one database share a scope:
    ``postgresql://alice:secret@DB.example.com:5432/shop?sslmode=require``
    -> ``postgresql://db.example.com/shop``.

    Returns None, unscoped as before scopes existed, when the string is not a
    URL or when an ``@`` follows the host. A password holding an unencoded
    ``/``, ``?`` or ``#`` ends the host early and leaves the rest of the
    password after it, so the parsed host can't be trusted to hold no secret.
    """
    if not connection_string or "://" not in connection_string:
        return None
    # In a MotherDuck URL the colon introduces a database name, not a port.
    parts = urlsplit(connection_string)
    database_url = connection_string
    schema_suffix = ""
    if not parts.query and not parts.fragment and SCHEMA_PATH_MARKER in parts.path:
        database_url, _, schema = connection_string.rpartition(SCHEMA_PATH_MARKER)
        schema_suffix = SCHEMA_PATH_MARKER + schema
    if database := motherduck_path(database_url):
        return "duckdb:///" + database + schema_suffix
    if _at_sign_after_host(parts):
        return None
    try:
        port = parts.port
    except ValueError:  # not a number, so the host was cut short too
        return None
    scheme = parts.scheme.lower()
    scheme = SCOPE_SCHEME_ALIASES.get(scheme, scheme)
    host = parts.hostname or ""
    if ":" in host:  # an IPv6 literal keeps its brackets
        host = f"[{host}]"
    if port is not None and port != SCOPE_DEFAULT_PORTS.get(scheme):
        host = f"{host}:{port}"
    path = parts.path.rstrip("/")
    segments = path.strip("/").split("/")
    if scheme == SCOPE_SCHEME_POSTGRES and segments[1:] == [POSTGRES_DEFAULT_SCHEMA]:
        # `/shop/public` is `/shop`: the same tables keep the same baselines (#68).
        path = f"/{segments[0]}"
    if scheme == DATABRICKS_SCHEME:
        query = parse_qs(parts.query)
        catalog = query.get(CATALOG_PARAM, [""])[0]
        schema = query.get(SCHEMA_PARAM, [""])[0]
        if not catalog or not schema:
            return None
        path = f"/{quote(catalog, safe='')}/{quote(schema, safe='')}"
    return f"{scheme}://{host}{path}"


def anomaly_to_dict(anomaly: dict) -> dict[str, Any]:
    """Normalize one anomaly into a JSON-safe dict for structured transports.

    The detector layer stores ``severity`` as a ``Severity`` enum; serialize it
    to its bare name (``"CRITICAL"``) so MCP/JSON consumers get a stable string
    rather than ``"Severity.CRITICAL"``. The structured fields (``column``,
    ``metric``, ``baseline``, ``current``, ``change_pct``, ``hint``) follow,
    each None when it does not apply.
    """
    return {
        "table": anomaly.get("table"),
        "type": anomaly.get("type"),
        "severity": severity_name(anomaly.get("severity", "")),
        "message": anomaly.get("message"),
        **anomaly_details(anomaly),
    }


def severity_counts(anomalies: list[dict]) -> dict[str, int]:
    """Count anomalies per severity, keyed ``critical``, ``warning`` and ``info``."""
    counts = {severity.value.lower(): 0 for severity in Severity}
    for anomaly in anomalies:
        name = severity_name(anomaly.get("severity", "")).lower()
        if name in counts:
            counts[name] += 1
    return counts


def severity_name(severity: object) -> str:
    """Bare severity name (``"CRITICAL"``) for an enum member or a stored string."""
    return str(severity).rsplit(".", 1)[-1]
