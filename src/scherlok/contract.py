"""Draft ODCS contracts from stored aggregate profiles only."""

from datetime import datetime
from math import ceil, floor, isfinite
from statistics import median
from uuid import NAMESPACE_URL, uuid5

from scherlok.detector.adaptive import (
    ADAPTIVE_HISTORY_LIMIT,
    ADAPTIVE_SCORE_THRESHOLD,
    MIN_ADAPTIVE_SAMPLES,
    adaptive_baseline,
)
from scherlok.detector.fields import METRIC_DISTINCT_COUNT, METRIC_NULL_RATE, METRIC_ROW_COUNT
from scherlok.service import SCHEMA_PROFILE, VOLUME_PROFILE
from scherlok.store.sqlite import DISTRIBUTION_PROFILE_PREFIX, ProfileStore

ODCS_API_VERSION = "v3.2.0"
ODCS_KIND = "DataContract"
ODCS_STATUS = "proposed"
ODCS_LIBRARY = "library"
ODCS_ROW_COUNT = "rowCount"
ODCS_NULL_VALUES = "nullValues"
ODCS_DUPLICATE_VALUES = "duplicateValues"


def _description(history: list[dict]) -> str:
    dates = [row["_created_at"] for row in history if row.get("_created_at")]
    span = f", {min(dates)[:10]} to {max(dates)[:10]}" if dates else ""
    return f"Learned from {len(history)} readings{span}; review before use."


def _history(store: ProfileStore, table: str, profile: str) -> list[dict]:
    return store.get_profile_history(
        table, profile, days=None, limit=ADAPTIVE_HISTORY_LIMIT,
        since=store.latest_approval_time(table),
    )


def _bounds(history: list[dict], metric: str) -> tuple[float, float] | None:
    baseline = adaptive_baseline(history, metric)
    if baseline:
        width = ADAPTIVE_SCORE_THRESHOLD * baseline.scale
        return baseline.center - width, baseline.center + width
    values = [
        r[metric] for r in history
        if type(r.get(metric)) in (int, float) and isfinite(r[metric])
    ]
    if len(values) >= MIN_ADAPTIVE_SAMPLES and len(set(values)) == 1:
        return float(median(values)), float(median(values))
    return None


def _same_reading(a: dict, b: dict) -> bool:
    try:
        first = datetime.fromisoformat(a["_created_at"])
        second = datetime.fromisoformat(b["_created_at"])
        return abs((first - second).total_seconds()) < 1
    except (KeyError, ValueError, TypeError):
        return False


def _rule(metric: str, history: list[dict], **kwargs: object) -> dict:
    return {"type": ODCS_LIBRARY, "metric": metric, "description": _description(history), **kwargs}


def volume_reading_count(store: ProfileStore, table: str) -> int:
    return len(_history(store, table, VOLUME_PROFILE))


def draft_contract(store: ProfileStore, table: str, scope: str | None = None) -> dict:
    """Read only the scoped store; never connect to a warehouse or enforce a contract."""
    schema = store.get_latest_profile(table, SCHEMA_PROFILE)
    if schema is None:
        raise ValueError(f"No stored schema for {table}; run watch first.")
    volume = _history(store, table, VOLUME_PROFILE)
    result = {
        "apiVersion": ODCS_API_VERSION,
        "kind": ODCS_KIND,
        "version": "0.1.0",
        "id": str(uuid5(NAMESPACE_URL, f"scherlok:{scope or ''}:{table}")),
        "name": table,
        "status": ODCS_STATUS,
        "schema": [{"name": table, "properties": []}],
    }
    obj = result["schema"][0]
    enough_history = len(volume) >= MIN_ADAPTIVE_SAMPLES
    counts = [r.get(METRIC_ROW_COUNT) for r in volume]
    bounds = _bounds(volume, METRIC_ROW_COUNT)
    if bounds and enough_history and all(type(n) in (int, float) and isfinite(n) for n in counts):
        if len(set(counts)) > 1 and all(
            a >= b for a, b in zip(counts, counts[1:])
        ):
            rule = _rule(
                ODCS_ROW_COUNT, volume, unit="rows",
                mustBeGreaterOrEqualTo=max(0, floor(min(counts)))
            )
        elif bounds[0] == bounds[1] and bounds[0].is_integer():
            rule = _rule(ODCS_ROW_COUNT, volume, unit="rows", mustBe=max(0, int(bounds[0])))
        else:
            rule = _rule(ODCS_ROW_COUNT, volume, unit="rows",
                         mustBeBetween=[max(0, floor(bounds[0])), max(0, ceil(bounds[1]))])
        obj["quality"] = [rule]
    for col in schema.get("columns", []):
        name = col.get("name")
        if not isinstance(name, str):
            continue
        prop = {"name": name}
        if col.get("type") is not None:
            prop["physicalType"] = str(col["type"])
        if col.get("nullable") is False:
            prop["required"] = True
        history = _history(store, table, f"{DISTRIBUTION_PROFILE_PREFIX}{name}")
        quality = []
        bounds = _bounds(history, METRIC_NULL_RATE)
        if bounds and enough_history:
            if all(r.get(METRIC_NULL_RATE) == 0 for r in history):
                quality.append(_rule(ODCS_NULL_VALUES, history, unit="percent", mustBe=0))
            else:
                quality.append(_rule(ODCS_NULL_VALUES, history, unit="percent",
                                     mustBeLessOrEqualTo=min(100, max(0, bounds[1] * 100))))
        # Profiles in one transaction have nearby timestamps; reject ambiguous matches.
        if len(history) == len(volume) and len(history) >= MIN_ADAPTIVE_SAMPLES and all(
            _same_reading(d, v) and isinstance(v.get(METRIC_ROW_COUNT), int)
            and v[METRIC_ROW_COUNT] > 0
            and d.get(METRIC_DISTINCT_COUNT) == v[METRIC_ROW_COUNT]
            for d, v in zip(history, volume)
        ):
            quality.append(_rule(ODCS_DUPLICATE_VALUES, history, mustBe=0))
        if quality:
            prop["quality"] = quality
        obj["properties"].append(prop)
    return result
