"""Freshness on load schedules that pause: a pause the schedule always has is no stall.

Each scenario runs the detector the way consecutive hourly `watch` runs do,
each run compared with the reading saved before it. A first attempt at #149
learned an expected age from the latest loads and read every night of a
business-hours pipeline as a stall, about nine alerts a night; it was
reverted. Whatever replaces it must keep these schedules quiet.
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from random import Random

import pytest

from scherlok.detector.freshness import detect_freshness_anomalies
from scherlok.profiler.freshness import (
    FRESHNESS_COLUMN,
    FRESHNESS_SOURCE,
    HOURS_SINCE_UPDATE,
    LAST_MODIFIED,
    SOURCE_METADATA,
)

TABLE = "orders"
MONDAY = datetime(2026, 11, 2, tzinfo=timezone.utc)
DAYS = 14
DAYS_PER_WEEK = 7
WEEKDAYS = 5
BUSINESS_HOURS = range(8, 21)  # loads at 08:00 through 20:00
WATCH_MINUTE = 30
SECONDS_PER_HOUR = 3600


def _hourly_loads(days: Iterable[int], hours: Iterable[int]) -> list[datetime]:
    return [MONDAY + timedelta(days=day, hours=hour) for day in days for hour in hours]


def _hourly_watches() -> list[datetime]:
    return [
        MONDAY + timedelta(hours=hour, minutes=WATCH_MINUTE) for hour in range(DAYS * 24)
    ]


def _alerts(loads: list[datetime], watches: list[datetime]) -> list[dict]:
    """Every freshness anomaly over ``watches``, each run against the previous reading."""
    anomalies: list[dict] = []
    previous: dict | None = None
    for now in watches:
        last_load = max((load for load in loads if load <= now), default=None)
        if last_load is None:
            continue
        reading = {
            LAST_MODIFIED: last_load.isoformat(),
            HOURS_SINCE_UPDATE: round((now - last_load).total_seconds() / SECONDS_PER_HOUR, 2),
            FRESHNESS_SOURCE: SOURCE_METADATA,
            FRESHNESS_COLUMN: None,
        }
        if previous is not None:
            anomalies.extend(detect_freshness_anomalies(TABLE, reading, previous))
        previous = reading
    return anomalies


@pytest.mark.parametrize(
    ("days", "hours"),
    [
        pytest.param(range(DAYS), range(24), id="hourly-around-the-clock"),
        pytest.param(range(DAYS), BUSINESS_HOURS, id="hourly-business-hours"),
        pytest.param(
            [day for day in range(DAYS) if day % DAYS_PER_WEEK < WEEKDAYS],
            BUSINESS_HOURS,
            id="hourly-business-hours-on-weekdays",
        ),
    ],
)
def test_a_pause_the_schedule_always_has_raises_nothing(days, hours):
    loads = _hourly_loads(days, hours)

    assert _alerts(loads, _hourly_watches()) == []

def _scheduled_reading(now: datetime, last_load: datetime) -> dict:
    return {
        "_created_at": now.isoformat(),
        LAST_MODIFIED: last_load.isoformat(),
        HOURS_SINCE_UPDATE: (now - last_load).total_seconds() / SECONDS_PER_HOUR,
        FRESHNESS_SOURCE: SOURCE_METADATA,
        FRESHNESS_COLUMN: None,
    }


@pytest.mark.parametrize("weekdays_only", [False, True])
def test_learned_business_schedule_ignores_nights_and_weekends(weekdays_only):
    loads = _hourly_loads(
        [d for d in range(42) if not weekdays_only or d % 7 < 5], BUSINESS_HOURS
    )
    history = []
    previous = None
    for hour in range(42 * 24):
        now = MONDAY + timedelta(hours=hour, minutes=30)
        last_load = max((load for load in loads if load <= now), default=None)
        if last_load is None:
            continue
        reading = _scheduled_reading(now, last_load)
        if previous is not None:
            alerts = detect_freshness_anomalies(
                TABLE, reading, previous, history=history[-35 * 24:], now=now
            )
            assert alerts == [], now
        history.append(reading)
        previous = reading


def test_daily_load_at_random_time_does_not_raise_critical():
    random = Random(1)
    loads = [MONDAY + timedelta(days=day, minutes=random.randint(120, 360)) for day in range(42)]
    history = []
    previous = None
    for hour in range(42 * 24):
        now = MONDAY + timedelta(hours=hour, minutes=WATCH_MINUTE)
        index = bisect_right(loads, now)
        if not index:
            continue
        reading = _scheduled_reading(now, loads[index - 1])
        if previous is not None and hour >= 21 * 24:
            alerts = detect_freshness_anomalies(
                TABLE, reading, previous, history=history[-35 * 24:], now=now
            )
            assert all(alert["severity"].value != "CRITICAL" for alert in alerts), now
        history.append(reading)
        previous = reading


def test_stalled_hourly_load_alerts_against_the_same_hour_of_week():
    now = MONDAY + timedelta(days=35, hours=10, minutes=30)
    history = [
        _scheduled_reading(
            now + timedelta(hours=hour) - timedelta(weeks=week),
            now + timedelta(hours=hour) - timedelta(weeks=week, minutes=30),
        )
        for week in range(1, 5)
        for hour in range(4)
    ]
    last_load = now - timedelta(minutes=90)
    previous = _scheduled_reading(now - timedelta(hours=1), last_load)
    severities = []
    for hours in range(1, 5):
        at = now + timedelta(hours=hours - 1)
        current = _scheduled_reading(at, last_load)
        alerts = detect_freshness_anomalies(TABLE, current, previous, history=history, now=at)
        severities.append(alerts[0]["severity"].value if alerts else None)
        previous = current
    assert severities == [None, "WARNING", "WARNING", "CRITICAL"]
    assert "at this hour of the week" in alerts[0]["message"]


def test_business_schedule_shifted_one_hour_does_not_alert():
    old_loads = _hourly_loads(
        [day for day in range(35) if day % 7 < 5], BUSINESS_HOURS
    )
    new_loads = _hourly_loads(
        [day for day in range(35, 42) if day % 7 < 5], range(9, 22)
    )
    loads = old_loads + new_loads
    history = []
    previous = None
    for hour in range(42 * 24):
        now = MONDAY + timedelta(hours=hour, minutes=30)
        index = bisect_right(loads, now)
        if not index:
            continue
        reading = _scheduled_reading(now, loads[index - 1])
        if previous is not None and hour >= 35 * 24:
            alerts = detect_freshness_anomalies(TABLE, reading, previous, history=history, now=now)
            assert alerts == [], now
        history.append(reading)
        previous = reading


def test_history_from_other_sources_and_repeated_loads_is_not_a_schedule():
    now = MONDAY + timedelta(days=35, hours=10, minutes=30)
    old_load = now - timedelta(weeks=5, minutes=30)
    history = [_scheduled_reading(now - timedelta(weeks=w), old_load) for w in range(1, 5)]
    current = _scheduled_reading(now, now - timedelta(hours=4))
    previous = _scheduled_reading(now - timedelta(hours=1), now - timedelta(hours=5))
    assert detect_freshness_anomalies(TABLE, current, previous, history=history, now=now) == []
    for entry in history:
        entry[FRESHNESS_SOURCE] = "column"
        entry[FRESHNESS_COLUMN] = "updated_at"
    assert detect_freshness_anomalies(TABLE, current, previous, history=history, now=now) == []

def test_weekday_daily_schedule_detects_first_missed_load():
    now = MONDAY + timedelta(days=37, hours=8)
    history = []
    for day in range(7, 35):
        at = MONDAY + timedelta(days=day, hours=8)
        last_day = day
        while last_day % 7 >= 5:
            last_day -= 1
        load = MONDAY + timedelta(days=last_day, hours=6)
        history.append(_scheduled_reading(at, load))
    friday_load = MONDAY + timedelta(days=32, hours=6)
    for day in (33, 34):
        weekend = MONDAY + timedelta(days=day, hours=8)
        current = _scheduled_reading(weekend, friday_load)
        previous = _scheduled_reading(weekend - timedelta(days=1), friday_load)
        alerts = detect_freshness_anomalies(TABLE, current, previous, history=history, now=weekend)
        assert alerts == []
    previous = _scheduled_reading(now - timedelta(days=1), now - timedelta(days=1, hours=2))
    current = _scheduled_reading(now, now - timedelta(days=1, hours=2))
    alerts = detect_freshness_anomalies(TABLE, current, previous, history=history, now=now)
    assert alerts[0]["severity"].value == "CRITICAL"
