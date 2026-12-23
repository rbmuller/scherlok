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


def adaptive_baseline(
    history: Iterable[Mapping[str, object]] | None,
    metric: str,
) -> AdaptiveBaseline | None:
    """Build a robust baseline from the latest valid historical values.

    The baseline is unavailable until five finite numeric observations exist,
    or when the historical metric has no usable variation.
    """
    if history is None:
        return None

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

    if len(values) < MIN_ADAPTIVE_SAMPLES:
        return None

    center = float(median(values))
    mad = float(median(abs(value - center) for value in values))
    scale = mad / MAD_NORMALIZATION
    if not isfinite(scale) or scale <= 0:
        return None

    return AdaptiveBaseline(center=center, scale=scale)
