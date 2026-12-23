"""Robust statistics for adaptive anomaly baselines."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import islice
from math import isfinite
from numbers import Number
from statistics import median
from typing import TypeVar

from scherlok.profiler.freshness import as_utc_datetime

ADAPTIVE_HISTORY_LIMIT = 30
DAYS_PER_WEEK = 7
WEEKDAY_HISTORY_LIMIT = ADAPTIVE_HISTORY_LIMIT * DAYS_PER_WEEK
MIN_ADAPTIVE_SAMPLES = 5
ADAPTIVE_SCORE_THRESHOLD = 3.0
MAD_NORMALIZATION = 0.6745
PROFILE_CREATED_AT = "_created_at"

_ProfileT = TypeVar("_ProfileT", bound=Mapping[str, object])


def profile_created_at(profile: Mapping[str, object]) -> datetime | None:
    """Return a profile's UTC ``_created_at`` timestamp, or None when absent or invalid."""
    return as_utc_datetime(profile.get(PROFILE_CREATED_AT))


def weekday_history(
    history: Sequence[_ProfileT],
    now: datetime | None = None,
) -> list[_ProfileT]:
    """Return history profiles recorded on the same UTC weekday as ``now``."""
    target_weekday = (now or datetime.now(timezone.utc)).weekday()
    return [
        profile
        for profile in history
        if (taken := profile_created_at(profile)) is not None
        and taken.weekday() == target_weekday
    ]


@dataclass(frozen=True)
class AdaptiveBaseline:
    """Median and scaled MAD for one historical metric."""

    center: float
    scale: float

    def score(self, value: Number) -> float | None:
        """Return the signed robust score for a finite numeric value."""
        if isinstance(value, bool) or not isinstance(value, Number):
            return None
        try:
            numeric_value = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not isfinite(numeric_value):
            return None
        return (numeric_value - self.center) / self.scale


def _metric_values(
    history: Iterable[Mapping[str, object]] | None,
    metric: str,
) -> list[float]:
    """Extract up to ``ADAPTIVE_HISTORY_LIMIT`` finite numeric values for ``metric``."""
    if history is None:
        return []

    values: list[float] = []
    for profile in islice(history, ADAPTIVE_HISTORY_LIMIT):
        if not isinstance(profile, Mapping):
            continue
        value = profile.get(metric)
        if isinstance(value, bool) or not isinstance(value, Number):
            continue
        try:
            numeric_value = float(value)
        except (TypeError, ValueError, OverflowError):
            continue
        if isfinite(numeric_value):
            values.append(numeric_value)
    return values


def adaptive_baseline(
    history: Iterable[Mapping[str, object]] | None,
    metric: str,
) -> AdaptiveBaseline | None:
    """Build a robust baseline from the latest valid historical values.

    The baseline is unavailable until five finite numeric observations exist,
    or when the historical metric has no usable variation.
    """
    values = _metric_values(history, metric)
    if len(values) < MIN_ADAPTIVE_SAMPLES:
        return None

    center = float(median(values))
    mad = float(median(abs(value - center) for value in values))
    scale = mad / MAD_NORMALIZATION
    if not isfinite(scale) or scale <= 0:
        return None

    return AdaptiveBaseline(center=center, scale=scale)


def weekday_baseline_differs(
    history: Sequence[Mapping[str, object]],
    same_weekday: Sequence[Mapping[str, object]],
    metric: str,
    *,
    now: datetime | None = None,
) -> bool:
    """True when ``same_weekday``'s median falls outside the other weekdays' baseline."""
    weekday_values = _metric_values(same_weekday, metric)
    if len(weekday_values) < MIN_ADAPTIVE_SAMPLES:
        return False

    target_weekday = (now or datetime.now(timezone.utc)).weekday()
    other_weekdays = [
        profile
        for profile in history
        if (taken := profile_created_at(profile)) is not None
        and taken.weekday() != target_weekday
    ]
    weekday_median = float(median(weekday_values))
    other_baseline = adaptive_baseline(other_weekdays, metric)
    if other_baseline is not None:
        score = other_baseline.score(weekday_median)
        return score is not None and abs(score) > ADAPTIVE_SCORE_THRESHOLD

    other_values = _metric_values(other_weekdays, metric)
    if len(other_values) < MIN_ADAPTIVE_SAMPLES:
        return False
    return weekday_median != float(median(other_values))
