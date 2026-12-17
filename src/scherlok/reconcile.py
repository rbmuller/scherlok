"""Check that an output table adds up against its input (`scherlok reconcile`, #111).

Comparing a table with its own history can't see a join that fans out on the
first build, or a total that changes while the row count stays the same.
This compares a pipeline's output (the target) with its input (the source),
in the same database: row counts, a key repeated in the target, keys lost or
added, and column totals.

With a rollup, the target is an aggregate holding one row per key of the
source, so its rows are compared with the source's distinct keys.

A column may have a different name on each side (`ColumnPair`): a key, a
total or the window column is then given as ``source=target``.

A window (`Window`) limits both tables to the rows whose column falls in a
range, so a partitioned or append-only table is not read in full. Its bounds
arrive as text and are bound as query parameters, never written into SQL.

It reads the warehouse only: nothing is saved to the profile store and no
run is recorded. Every number reported is a count or a total; no query reads
a key value back. A database error is reported by its type and never by its
text, because a conversion error quotes the value it could not convert.

Every finding is CRITICAL: an output that doesn't add up is wrong, not
suspicious, so any finding fails the run.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, TypeVar

from scherlok.alerter.exitcode import FAIL_ON_CRITICAL, fails_gate
from scherlok.connectors.base import (
    KEY_STATS,
    BaseConnector,
    InvalidTableNameError,
    RowWindow,
    is_numeric_type,
)
from scherlok.detector.anomaly_types import (
    DUPLICATE_KEYS,
    EXTRA_KEYS,
    MISSING_KEYS,
    ROW_COUNT_MISMATCH,
    SUM_MISMATCH,
)
from scherlok.detector.fields import (
    METRIC_DUPLICATE_KEYS,
    METRIC_EXTRA_KEYS,
    METRIC_MISSING_KEYS,
    METRIC_ROW_COUNT,
    METRIC_SUM,
    make_anomaly,
)
from scherlok.detector.severity import Severity
from scherlok.profiler.freshness import DATE_TYPE, TEMPORAL_TYPE_PREFIXES
from scherlok.service import ANOMALIES_KEY, anomaly_to_dict, severity_counts

# The finding types, in the order they are reported.
RECONCILE_TYPES = (ROW_COUNT_MISMATCH, DUPLICATE_KEYS, MISSING_KEYS, EXTRA_KEYS, SUM_MISMATCH)

# Row counts, repeated keys and totals compare the source (`baseline`) with
# the target (`current`). Missing and extra keys compare the count found
# (`current`) with the zero expected (`baseline`).
EXPECTED_UNMATCHED_KEYS = 0
EXPECTED_ROLLUP_DUPLICATES = 0

# Result keys, shared by `scherlok reconcile --output json` and MCP `reconcile`.
SOURCE_KEY = "source"
TARGET_KEY = "target"
TABLE_KEY = "table"
SUMS_KEY = "sums"
KEY_COLUMNS_KEY = "key"
SUM_COLUMNS_KEY = "sum"
ROLLUP_KEY = "rollup"
WINDOW_KEY = "window"
WINDOW_SOURCE_COLUMN_KEY = "source_column"
WINDOW_TARGET_COLUMN_KEY = "target_column"
WINDOW_SINCE_KEY = "since"
WINDOW_UNTIL_KEY = "until"

# Substrings that mark a text column in every dialect: varchar, character
# varying, text, string, nchar.
TEXT_TYPE_MARKERS = ("char", "text", "string")
# A list or a struct of a supported type is not one: `VARCHAR[]`, `ARRAY<DATE>`.
NESTED_TYPE_MARKERS = ("[", "<", "array", "list", "struct", "map", "union")
WINDOW_TYPES_HINT = "a date, a timestamp, a number or text"
UTC_SUFFIX = "z"
UTC_OFFSET = "+00:00"
# `datetime.fromisoformat` on Python 3.10 reads a fraction of three or six
# digits only, so any fraction is brought to six.
SECOND_FRACTION = re.compile(r"\.(\d+)")
MICROSECOND_DIGITS = 6

# Upper bound on key and on sum columns, which also bounds the output size.
MAX_COLUMNS = 32

KEY_SEPARATOR = ", "
COLUMN_PAIR_SEPARATOR = "="
KEY_KIND = "key"
SUM_KIND = "sum"
WINDOW_KIND = "window"
NULL_TOTAL = "NULL"

T = TypeVar("T")


class ReconcileError(RuntimeError):
    """Raised when a reconcile query fails; the message never quotes the database."""


@dataclass(frozen=True)
class ColumnPair:
    """A column of the source and the column of the target it is compared with."""

    source: str
    target: str

    @classmethod
    def parse(cls, spec: str, kind: str) -> ColumnPair:
        """Read ``name``, the same on both sides, or ``source=target``.

        The first ``=`` separates the two names, so a column whose own name
        holds one can't be named. ``kind`` (key, sum, window) only names the
        column in the error raised for an empty name.
        """
        source, separator, target = spec.partition(COLUMN_PAIR_SEPARATOR)
        if not separator:
            target = source
        if not source or not target:
            raise ValueError(f"Empty {kind} column name.")
        return cls(source=source, target=target)

    @property
    def label(self) -> str:
        """How the pair is written and reported: one name, or ``source=target``."""
        if self.source == self.target:
            return self.source
        return f"{self.source}{COLUMN_PAIR_SEPARATOR}{self.target}"


@dataclass(frozen=True)
class Window:
    """The rows to reconcile: those whose ``column`` is in ``[since, until)``.

    ``since`` and ``until`` are text, as typed or as an agent sent them; they
    are read against the column's type in each table. The column must hold the
    same value for a row on both sides (an event or partition date), not a
    load time, which differs between a source and its target.
    ``target_column`` names it in the target when the name differs there.
    """

    column: str
    since: str
    until: str | None = None
    target_column: str | None = None

    @property
    def columns(self) -> ColumnPair:
        return ColumnPair(source=self.column, target=self.target_column or self.column)

    def to_dict(self) -> dict[str, str | None]:
        return {
            WINDOW_SOURCE_COLUMN_KEY: self.columns.source,
            WINDOW_TARGET_COLUMN_KEY: self.columns.target,
            WINDOW_SINCE_KEY: self.since,
            WINDOW_UNTIL_KEY: self.until,
        }


@dataclass
class TableTotals:
    """Counts and totals of one side of a reconcile, as the connector returned them."""

    table: str
    row_count: int
    null_keys: int | None = None
    distinct_keys: int | None = None
    duplicate_keys: int | None = None
    duplicate_rows: int | None = None
    sums: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe form: integers stay exact, other totals become floats."""
        return {
            TABLE_KEY: self.table,
            **{name: getattr(self, name) for name in KEY_STATS},
            SUMS_KEY: {column: json_number(total) for column, total in self.sums.items()},
        }


@dataclass
class ReconcileResult:
    """Outcome of reconciling a target table against its source. Nothing is saved."""

    source: TableTotals
    target: TableTotals
    key_columns: list[str]
    sum_columns: list[str]
    tolerance: float
    rollup: bool = False
    window: Window | None = None
    missing_keys: int | None = None
    extra_keys: int | None = None
    anomalies: list[dict] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not fails_gate(self.anomalies, FAIL_ON_CRITICAL)

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe form shared by `scherlok reconcile --output json` and MCP `reconcile`."""
        return {
            "passed": self.passed,
            SOURCE_KEY: self.source.to_dict(),
            TARGET_KEY: self.target.to_dict(),
            KEY_COLUMNS_KEY: list(self.key_columns),
            SUM_COLUMNS_KEY: list(self.sum_columns),
            "tolerance": self.tolerance,
            ROLLUP_KEY: self.rollup,
            WINDOW_KEY: self.window.to_dict() if self.window else None,
            MISSING_KEYS: self.missing_keys,
            EXTRA_KEYS: self.extra_keys,
            "anomaly_count": len(self.anomalies),
            **severity_counts(self.anomalies),
            ANOMALIES_KEY: [anomaly_to_dict(anomaly) for anomaly in self.anomalies],
        }


def validate_reconcile_args(
    source: str,
    target: str,
    key_columns: Sequence[str] | None,
    sum_columns: Sequence[str] | None,
    tolerance: float,
    rollup: bool = False,
) -> tuple[list[str], list[str]]:
    """Check the arguments before any query; return the key and sum columns, deduplicated.

    A column is a name, or ``source=target`` when the two tables name it
    differently (`split_columns` gives each side's names).

    Raises ValueError for an empty or identical table pair, an empty or
    excess column list entry, a tolerance that is negative or not finite
    (NaN would compare false and pass every total), or a rollup without the
    key the target has one row for.
    """
    if not source or not target:
        raise ValueError("Both a source and a target table are required.")
    if source == target:
        raise ValueError("Source and target must be different tables.")
    if not math.isfinite(tolerance) or tolerance < 0:
        raise ValueError(f"Tolerance must be a finite number of 0 or more, got {tolerance}.")
    keys = _unique_columns(key_columns, KEY_KIND)
    sums = _unique_columns(sum_columns, SUM_KIND)
    if rollup and not keys:
        raise ValueError("A rollup needs a key: name the columns the target has one row for.")
    return keys, sums


def validate_window(
    column: str | None, since: str | None, until: str | None
) -> Window | None:
    """Check the window arguments before any query; None when no window was asked for.

    Raises ValueError when a bound comes without a column, or a column without
    its lower bound. The bounds themselves are read later, against the
    column's type (`parse_window_value`).
    """
    if column is None:
        if since is not None or until is not None:
            raise ValueError("A window needs its column: give the window column too.")
        return None
    columns = ColumnPair.parse(column, WINDOW_KIND)
    if since is None:
        raise ValueError(f"A window on {columns.label} needs a since value to start from.")
    target_column = None if columns.target == columns.source else columns.target
    return Window(column=columns.source, since=since, until=until, target_column=target_column)


def split_columns(columns: Sequence[str]) -> tuple[list[str], list[str]]:
    """The source's names and the target's names of ``columns``, in the same order."""
    pairs = [ColumnPair.parse(column, KEY_KIND) for column in columns]
    return [pair.source for pair in pairs], [pair.target for pair in pairs]


def parse_window_value(text: str, column_type: str, bound: str, column: str) -> Any:
    """Read one window bound as a value of the column's type family.

    A date column takes ``YYYY-MM-DD``. A timestamp column takes ISO 8601,
    where a date alone is its midnight and a time without a zone is UTC; the
    result is an aware UTC datetime. A numeric column takes a number, and a
    text column takes the text as it is. ``bound`` (``since`` or ``until``)
    and ``column`` only name the value in the error.

    Raises ValueError for text the type can't hold, and for a column of any
    other type.
    """
    normalized = column_type.strip().lower()
    if not any(marker in normalized for marker in NESTED_TYPE_MARKERS):
        try:
            if normalized == DATE_TYPE:
                return date.fromisoformat(text.strip())
            if normalized.startswith(TEMPORAL_TYPE_PREFIXES):
                return _parse_timestamp(text)
            if is_numeric_type(column_type):
                return _parse_number(text)
        except (ValueError, InvalidOperation) as exc:
            raise ValueError(
                f"Invalid {bound} value {text!r} for {column}, a {column_type} column."
            ) from exc
        if any(marker in normalized for marker in TEXT_TYPE_MARKERS):
            return text
    raise ValueError(
        f"Can't put a window on {column}: its type is {column_type}. "
        f"Use {WINDOW_TYPES_HINT} column."
    )


def reconcile_tables(
    connector: BaseConnector,
    source: str,
    target: str,
    *,
    key_columns: Sequence[str] | None = None,
    sum_columns: Sequence[str] | None = None,
    tolerance: float = 0.0,
    window: Window | None = None,
    rollup: bool = False,
) -> ReconcileResult:
    """Compare ``target`` with the ``source`` it was built from, in one database.

    Always compares row counts. With ``key_columns``: keys repeated in the
    target, source keys missing from it and target keys the source lacks;
    rows with a NULL in a key column are counted apart (``null_keys``) and
    never matched. With ``sum_columns``: each column's total, which may
    differ by at most ``tolerance`` (absolute, inclusive; a total with no
    non-NULL value counts as 0). With a ``window``, every one of those reads
    only its rows, on both sides. Saves nothing.

    ``rollup`` says the target is an aggregate with one row per key of the
    source. Its rows with a key are then compared with the source's distinct
    keys, not with its rows, and a key the source repeats is expected. The
    other checks are the same: a key repeated in the target still fails.

    Raises ValueError for invalid arguments, table names or window bounds,
    and ReconcileError when a query fails.
    """
    keys, sums = validate_reconcile_args(
        source, target, key_columns, sum_columns, tolerance, rollup
    )
    source_keys, target_keys = split_columns(keys)
    source_sums, target_sums = split_columns(sums)
    source_rows = target_rows = None
    if window is not None:
        source_rows = _row_window(connector, source, window.columns.source, window)
        target_rows = _row_window(connector, target, window.columns.target, window)
    source_totals = _table_totals(
        connector, source, source_keys, dict(zip(sums, source_sums, strict=True)), source_rows
    )
    target_totals = _table_totals(
        connector, target, target_keys, dict(zip(sums, target_sums, strict=True)), target_rows
    )
    result = ReconcileResult(
        source=source_totals,
        target=target_totals,
        key_columns=keys,
        sum_columns=sums,
        tolerance=tolerance,
        rollup=rollup,
        window=window,
    )
    if keys:
        result.missing_keys = _run_query(
            f"count the keys of {source} missing from {target}",
            connector.count_unmatched_keys,
            source, target, source_keys, source_rows, target_rows, target_keys,
        )
        result.extra_keys = _run_query(
            f"count the keys of {target} missing from {source}",
            connector.count_unmatched_keys,
            target, source, target_keys, target_rows, source_rows, source_keys,
        )
    result.anomalies = _findings(result)
    return result


def json_number(value: Any) -> int | float | None:
    """A driver's count or total as a JSON number; None for NULL, NaN or infinity."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    number = value if isinstance(value, Decimal) else Decimal(repr(float(value)))
    if not number.is_finite():
        return None
    if number == number.to_integral_value():
        return int(number)
    return float(number)


def sums_match(source_total: Any, target_total: Any, tolerance: float) -> bool:
    """True when two totals differ by at most ``tolerance``.

    Compared as decimals, so a DECIMAL column is exact and a float total is
    taken at the value it prints as: 100.01 against 100.0 differs by exactly
    0.01. A NULL total (no non-NULL value) counts as 0. NaN never matches;
    infinity matches only the same infinity.
    """
    source_value = _as_decimal(source_total)
    target_value = _as_decimal(target_total)
    if not (source_value.is_finite() and target_value.is_finite()):
        return source_value == target_value
    return abs(target_value - source_value) <= _as_decimal(tolerance)


def _unique_columns(columns: Sequence[str] | None, kind: str) -> list[str]:
    """Each column once, as its pair is written: ``a=a`` and ``a`` are one column."""
    unique = list(dict.fromkeys(ColumnPair.parse(column, kind).label for column in columns or ()))
    if len(unique) > MAX_COLUMNS:
        raise ValueError(f"At most {MAX_COLUMNS} {kind} columns, got {len(unique)}.")
    return unique


def _run_query(step: str, query: Callable[..., T], *args: Any) -> T:
    """Run one connector query; a failure names the step and the error type only.

    The database's message is dropped because it can quote a row value: a
    key compared across types fails with the value that wouldn't convert.
    """
    try:
        return query(*args)
    except (InvalidTableNameError, NotImplementedError):
        raise
    except Exception as exc:
        raise ReconcileError(
            f"Could not {step} ({type(exc).__name__}). Check that both tables and every "
            "key and sum column exist, and that each key column has the same type in both "
            "tables. The database's message is not shown because it can quote row values."
        ) from exc


def _row_window(
    connector: BaseConnector, table: str, column: str, window: Window
) -> RowWindow:
    """``window`` as values the connector can bind against ``column`` of ``table``.

    Each side reads the same text against its own column's type, so a
    timestamp in the source can face a date in the target.
    """
    column_type = _run_query(
        f"read the type of {column} in {table}", connector.get_column_type, table, column
    )
    if column_type is None:
        raise ValueError(f"Window column {column} not found in {table}.")
    since = parse_window_value(window.since, column_type, WINDOW_SINCE_KEY, column)
    until = None
    if window.until is not None:
        until = parse_window_value(window.until, column_type, WINDOW_UNTIL_KEY, column)
        if until <= since:
            raise ValueError(
                f"The window on {column} is empty: until ({window.until}) "
                f"must come after since ({window.since})."
            )
    return RowWindow(
        column=column,
        since=connector.window_parameter(since, column_type),
        until=None if until is None else connector.window_parameter(until, column_type),
    )


def _parse_timestamp(text: str) -> datetime:
    value = text.strip()
    if value.lower().endswith(UTC_SUFFIX):
        value = value[: -len(UTC_SUFFIX)] + UTC_OFFSET
    value = SECOND_FRACTION.sub(_six_digit_fraction, value, count=1)
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _six_digit_fraction(fraction: re.Match[str]) -> str:
    digits = fraction.group(1)[:MICROSECOND_DIGITS].ljust(MICROSECOND_DIGITS, "0")
    return f".{digits}"


def _parse_number(text: str) -> int | Decimal:
    value = text.strip()
    try:
        return int(value)
    except ValueError:
        number = Decimal(value)
    if not number.is_finite():
        raise ValueError(f"{text!r} is not a finite number")
    return number


def _table_totals(
    connector: BaseConnector,
    table: str,
    keys: list[str],
    sums: dict[str, str],
    rows: RowWindow | None = None,
) -> TableTotals:
    """Counts and totals of one side. ``sums`` maps each total's label to this side's column."""
    stats = _run_query(
        f"count the rows and keys of {table}", connector.get_key_stats, table, keys, rows
    )
    totals = TableTotals(table=table, **stats)
    if sums:
        fetched = _run_query(
            f"sum the columns of {table}",
            connector.get_column_sums, table, list(dict.fromkeys(sums.values())), rows,
        )
        totals.sums = {label: fetched[column] for label, column in sums.items()}
    return totals


def _findings(result: ReconcileResult) -> list[dict]:
    source, target = result.source, result.target
    findings: list[dict] = []

    if result.rollup:
        # One target row per source key; rows with a NULL key have none to match.
        expected, keyed_rows = source.distinct_keys, target.row_count - target.null_keys
        if expected != keyed_rows:
            findings.append(_finding(
                result, ROW_COUNT_MISMATCH,
                f"Rows differ from the distinct {_key_label(result.key_columns)} values of "
                f"{source.table}: {expected:,} -> {keyed_rows:,} ({keyed_rows - expected:+,})",
                metric=METRIC_ROW_COUNT, baseline=expected, current=keyed_rows,
            ))
    elif source.row_count != target.row_count:
        findings.append(_finding(
            result, ROW_COUNT_MISMATCH,
            f"Row count differs from {source.table}: {source.row_count:,} -> "
            f"{target.row_count:,} ({target.row_count - source.row_count:+,})",
            metric=METRIC_ROW_COUNT, baseline=source.row_count, current=target.row_count,
        ))

    if result.key_columns:
        key_label = _key_label(result.key_columns)
        if target.duplicate_keys:
            # The source of a rollup repeats its keys by design, so none are expected.
            expected_duplicates = EXPECTED_ROLLUP_DUPLICATES if result.rollup else (
                source.duplicate_keys
            )
            compared_with = "a rollup has one row per key" if result.rollup else (
                f"{source.table} has {source.duplicate_keys:,}"
            )
            findings.append(_finding(
                result, DUPLICATE_KEYS,
                f"{target.duplicate_keys:,} {key_label} values appear more than once "
                f"({target.duplicate_rows:,} extra rows); {compared_with}",
                column=key_label, metric=METRIC_DUPLICATE_KEYS,
                baseline=expected_duplicates, current=target.duplicate_keys,
            ))
        if result.missing_keys:
            findings.append(_finding(
                result, MISSING_KEYS,
                f"{result.missing_keys:,} of {source.distinct_keys:,} {key_label} values in "
                f"{source.table} are missing",
                column=key_label, metric=METRIC_MISSING_KEYS,
                baseline=EXPECTED_UNMATCHED_KEYS, current=result.missing_keys,
            ))
        if result.extra_keys:
            findings.append(_finding(
                result, EXTRA_KEYS,
                f"{result.extra_keys:,} of {target.distinct_keys:,} {key_label} values are "
                f"not in {source.table}",
                column=key_label, metric=METRIC_EXTRA_KEYS,
                baseline=EXPECTED_UNMATCHED_KEYS, current=result.extra_keys,
            ))

    for column in result.sum_columns:
        source_total, target_total = source.sums[column], target.sums[column]
        if sums_match(source_total, target_total, result.tolerance):
            continue
        findings.append(_finding(
            result, SUM_MISMATCH,
            f"Total of {column} differs from {source.table}: {format_total(source_total)} -> "
            f"{format_total(target_total)} (tolerance {result.tolerance:g})",
            column=column, metric=METRIC_SUM,
            baseline=json_number(source_total), current=json_number(target_total),
        ))
    return findings


def _finding(
    result: ReconcileResult,
    finding_type: str,
    message: str,
    *,
    metric: str,
    baseline: int | float | None,
    current: int | float | None,
    column: str | None = None,
) -> dict[str, Any]:
    """One CRITICAL anomaly on the target, with the structured fields (#108) filled in."""
    return make_anomaly(
        result.target.table, finding_type, message, Severity.CRITICAL,
        column=column, metric=metric, baseline=baseline, current=current,
    )


def format_total(value: Any) -> str:
    """A total for a message: grouped digits, or NULL when the column had no value."""
    if value is None:
        return NULL_TOTAL
    return f"{value:,}"


def _key_label(key_columns: list[str]) -> str:
    if len(key_columns) == 1:
        return key_columns[0]
    return f"({KEY_SEPARATOR.join(key_columns)})"


def _as_decimal(value: Any) -> Decimal:
    if value is None:
        return Decimal(0)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    return Decimal(repr(float(value)))
