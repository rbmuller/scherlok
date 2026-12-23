"""Freshness anomaly detection — tables not updated within expected cadence."""

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from scherlok.detector.adaptive import PROFILE_CREATED_AT, profile_created_at
from scherlok.detector.anomaly_types import FRESHNESS_CRITICAL, FRESHNESS_STALE
from scherlok.detector.fields import METRIC_HOURS_SINCE_UPDATE, make_anomaly
from scherlok.detector.severity import Severity
from scherlok.profiler.freshness import (
    FRESHNESS_COLUMN,
    FRESHNESS_SOURCE,
    HOURS_SINCE_UPDATE,
    LAST_MODIFIED,
    SOURCE_COLUMN,
    SOURCE_METADATA,
    as_utc_datetime,
)

# If hours_since_update doubles vs stored profile, something may be wrong
FRESHNESS_WARNING_MULTIPLIER = 2.0
FRESHNESS_CRITICAL_MULTIPLIER = 4.0
# Floor for the expected age: a table whose usual age is under an hour
# must still reach 2h/4h before alerting, but a missed load is compared
# against this floor instead of skipping the check entirely.
FRESHNESS_MIN_HOURS = 1.0
FRESHNESS_HISTORY_DAYS = 35
MIN_WEEKLY_SAMPLES = 3
RECENT_HISTORY_EXCLUSION = timedelta(hours=12)


def _scheduled_age(
    history: Sequence[dict], source: tuple[str, str | None], now: datetime
) -> float | None:
    """Allow an hour of schedule movement on either side of the current UTC hour."""
    hours = {
        ((now + timedelta(hours=offset)).weekday(), (now + timedelta(hours=offset)).hour)
        for offset in (-1, 0, 1)
    }
    center = (now.weekday(), now.hour)
    samples: dict[tuple[int, int], dict[object, float]] = {hour: {} for hour in hours}
    weeks: dict[tuple[int, int], set[tuple[int, int]]] = {hour: set() for hour in hours}
    for profile in sorted(history, key=lambda item: str(item.get(PROFILE_CREATED_AT) or "")):
        taken = profile_created_at(profile)
        updated = as_utc_datetime(profile.get(LAST_MODIFIED))
        age = profile.get(HOURS_SINCE_UPDATE)
        if (
            taken is None
            or updated is None
            or not isinstance(age, (int, float))
            or age < 0
            or taken >= now - RECENT_HISTORY_EXCLUSION
            or (taken.weekday(), taken.hour) not in hours
            or _source(profile) != source
        ):
            continue
        hour = (taken.weekday(), taken.hour)
        week = taken.isocalendar()[:2]
        if week in weeks[hour] or updated in samples[hour]:
            continue
        weeks[hour].add(week)
        samples[hour][updated] = float(age)
    if len(samples[center]) < MIN_WEEKLY_SAMPLES:
        return None
    return max(
        max(values.values()) for values in samples.values() if len(values) >= MIN_WEEKLY_SAMPLES
    )


def detect_freshness_anomalies(
    table: str,
    current_profile: dict,
    stored_profile: dict,
    *,
    history: Sequence[dict] = (),
    now: datetime | None = None,
) -> list[dict]:
    """Compare current freshness against stored profile.

    Returns a list of anomaly dicts when a table hasn't been updated
    within its expected cadence. Ages read from different sources (metadata,
    or another column) are not compared; a profile saved before sources were
    recorded counts as metadata.
    """
    anomalies: list[dict] = []

    current_hours = current_profile.get(HOURS_SINCE_UPDATE)
    stored_hours = stored_profile.get(HOURS_SINCE_UPDATE)

    if current_hours is None or stored_hours is None:
        return anomalies

    source, column = _source(current_profile)
    if (source, column) != _source(stored_profile):
        return anomalies

    scheduled_age = _scheduled_age(history, (source, column), now or datetime.now(timezone.utc))
    usual_hours = stored_hours if scheduled_age is None else scheduled_age
    expected_hours = max(usual_hours, FRESHNESS_MIN_HOURS)
    ratio = current_hours / expected_hours
    basis = f"; based on {column}" if source == SOURCE_COLUMN else ""
    if scheduled_age is not None:
        expectation = f"usual ~{usual_hours:.1f}h at this hour of the week, {ratio:.1f}x overdue"
    elif usual_hours < FRESHNESS_MIN_HOURS:
        expectation = (
            f"usual age ~{usual_hours:.1f}h; "
            f"{ratio:.1f}x the {FRESHNESS_MIN_HOURS:.1f}h minimum"
        )
    else:
        expectation = f"expected ~{usual_hours:.1f}h, {ratio:.1f}x overdue"

    if ratio >= FRESHNESS_CRITICAL_MULTIPLIER:
        anomaly_type = FRESHNESS_CRITICAL
        severity = Severity.CRITICAL
        message = (
            f"Table has not been updated for {current_hours:.1f}h "
            f"({expectation}{basis})"
        )
    elif ratio >= FRESHNESS_WARNING_MULTIPLIER:
        anomaly_type = FRESHNESS_STALE
        severity = Severity.WARNING
        message = (
            f"Table update delayed: {current_hours:.1f}h since last update "
            f"({expectation}{basis})"
        )
    else:
        return anomalies

    anomalies.append(make_anomaly(
        table,
        anomaly_type,
        message,
        severity,
        column=column,
        metric=METRIC_HOURS_SINCE_UPDATE,
        baseline=usual_hours,
        current=current_hours,
    ))
    return anomalies


def _source(profile: dict) -> tuple[str, str | None]:
    """Where a profile's age came from: (source, column)."""
    return profile.get(FRESHNESS_SOURCE) or SOURCE_METADATA, profile.get(FRESHNESS_COLUMN)
