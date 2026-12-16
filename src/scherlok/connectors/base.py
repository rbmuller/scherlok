"""Abstract base connector for database backends."""

import re
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

# Keys of `get_key_stats`. Counts only: a key value is never read back.
ROW_COUNT = "row_count"
NULL_KEYS = "null_keys"
DISTINCT_KEYS = "distinct_keys"
DUPLICATE_KEYS = "duplicate_keys"
DUPLICATE_ROWS = "duplicate_rows"
KEY_STATS = (ROW_COUNT, NULL_KEYS, DISTINCT_KEYS, DUPLICATE_KEYS, DUPLICATE_ROWS)

TABLE_NAME_SEPARATOR = "."
DATETIME_PRECISION = "datetime_precision"
_DOUBLE_QUOTE = '"'

# Keys and query aliases shared by the column-statistics connectors.
STAT_NULL_COUNT = "null_count"
STAT_DISTINCT_COUNT = "distinct_count"
STAT_MEAN = "mean"
STAT_STDDEV = "stddev"
STAT_INVALID_NUMERIC_COUNT = "invalid_numeric_count"
STAT_NULL_COUNT_ALIAS = "null_count_{}"
STAT_DISTINCT_COUNT_ALIAS = "distinct_count_{}"
STAT_MEAN_ALIAS = "mean_{}"
STAT_STDDEV_ALIAS = "stddev_{}"
STAT_INVALID_NUMERIC_COUNT_ALIAS = "invalid_numeric_count_{}"

# Result aliases of the reconcile queries, lower case so every driver returns
# them under the same name.
_TABLE_ROWS = "table_rows"
_KEYED_ROWS = "keyed_rows"
_KEY_ROWS = "key_rows"
_UNMATCHED_KEYS = "unmatched_keys"
_SUM_ALIAS = "sum_{}"
_LATEST_ALIAS = "latest"
TABLE_STATS_CHUNK_SIZE = 50
INCREMENT_ROW_COUNT = "increment_row_count"
INCREMENT_WATERMARK = "increment_watermark"
INCREMENT_WATERMARK_PARAMETER_NAME = "increment_after"
INCREMENT_UNTIL_PARAMETER_NAME = "increment_until"
INCREMENT_FUTURE_TOLERANCE = timedelta(minutes=5)
INCREMENT_NULL_COUNT_ALIAS = "increment_null_count_{}"
INCREMENT_MEAN_ALIAS = "increment_mean_{}"
NUMERIC_TYPE_NAMES = frozenset({
    "bigint", "bigserial", "bignum", "bignumeric", "decimal", "double", "float", "float4",
    "float8", "float64", "hugeint", "int", "int2", "int4", "int8", "int64", "integer",
    "mediumint", "number", "numeric", "real", "serial", "smallint", "tinyint", "ubigint",
    "uhugeint", "uinteger", "usmallint", "utinyint",
})


@dataclass(frozen=True)
class RelationNamespace:
    """The database and schema whose tables `list_tables` returns; None where unknown."""

    database: str | None = None
    schema: str | None = None


UNKNOWN_NAMESPACE = RelationNamespace()


@dataclass(frozen=True)
class IncrementStats:
    """Aggregate statistics for rows newer than a table's previous watermark."""

    row_count: int
    columns: dict[str, dict[str, int | float | None]]
    watermark: date | datetime | str | None


def is_numeric_type(data_type: object) -> bool:
    """Whether warehouse metadata describes a scalar numeric column."""
    if not isinstance(data_type, str):
        return False
    lowered = data_type.strip().lower()
    if any(marker in lowered for marker in ("[]", "array<", "list<")):
        return False
    normalized = lowered.split("(", 1)[0].strip()
    if lowered.startswith("tinyint(1)"):
        return False
    return normalized.split()[0] in NUMERIC_TYPE_NAMES if normalized else False


class InvalidTableNameError(ValueError):
    """Raised for a table name a connector cannot address, such as `raw..orders`."""


def split_table_name(table: str, max_parts: int) -> list[str]:
    """Split a dotted table name (`orders`, `raw.orders`, `db.raw.orders`) into parts.

    A dot always separates parts, so a table whose own name holds a dot
    can't be addressed this way. Empty parts and more than ``max_parts``
    parts raise ``InvalidTableNameError``.
    """
    parts = table.split(TABLE_NAME_SEPARATOR)
    if len(parts) > max_parts or not all(parts):
        raise InvalidTableNameError(
            f"Invalid table name {table!r}: use up to {max_parts} non-empty, "
            "dot-separated parts, such as schema.table."
        )
    return parts


def quote_ansi_identifier(identifier: str) -> str:
    """Quote an identifier the SQL-standard way: in double quotes, doubling any inside."""
    return f"{_DOUBLE_QUOTE}{identifier.replace(_DOUBLE_QUOTE, _DOUBLE_QUOTE * 2)}{_DOUBLE_QUOTE}"


class BaseConnector(ABC):
    """Base class that all database connectors must implement."""

    # Most dot-separated parts a table name may have in `reconcile`
    # (database.schema.table); see `split_table_name`.
    MAX_TABLE_NAME_PARTS = 3

    def __init__(self, connection_string: str) -> None:
        self.connection_string = connection_string
        self._last_error: str | None = None

    @property
    def last_error(self) -> str | None:
        """Friendly, actionable description of the most recent failure, or None."""
        return self._last_error

    @abstractmethod
    def connect(self) -> bool:
        """Validate and establish a connection. Return True on success.

        On failure, implementations should set ``self._last_error`` to a
        short, actionable string (no traceback) before returning False.
        """
        ...

    @abstractmethod
    def list_tables(self) -> list[str]:
        """List all user tables in the database."""
        ...

    @abstractmethod
    def get_row_count(self, table: str) -> int:
        """Return the row count for a given table."""
        ...

    @abstractmethod
    def get_columns(self, table: str) -> list[dict]:
        """Return column metadata: [{"name", "type", "nullable"}]."""
        ...

    @abstractmethod
    def get_column_stats(self, table: str, column: str) -> dict:
        """Return column statistics: null_count, distinct_count, mean, stddev.

        Aggregates only. Never return a value read from a row (top values,
        min, max): the profile store would keep a plain-text copy of it.
        """
        ...

    def get_table_stats(
        self,
        table: str,
        columns: Sequence[dict],
        *,
        freshness_column: str | None = None,
        after: date | datetime | str | None = None,
    ) -> dict[str, dict] | IncrementStats:
        """Return aggregate statistics for every named column in ``table``.

        The default preserves compatibility for connectors without a batched
        implementation. Connectors may override this to run one query per
        chunk of columns. With both ``freshness_column`` and ``after``, return
        one aggregate profile of rows strictly newer than ``after``.
        """
        if freshness_column is not None or after is not None:
            if freshness_column is None or after is None:
                raise ValueError("freshness_column and after must be provided together")
            return self._get_increment_stats(table, columns, freshness_column, after)
        return {column["name"]: self.get_column_stats(table, column["name"]) for column in columns}

    def _get_increment_stats(
        self,
        table: str,
        columns: Sequence[dict],
        freshness_column: str,
        after: date | datetime | str,
    ) -> IncrementStats:
        """Profile new rows in one query without returning values from rows."""
        quoted_freshness_column = self._quote_column(freshness_column)
        freshness_column_info = next(
            (column for column in columns if column["name"] == freshness_column),
            {},
        )
        freshness_type = freshness_column_info.get("type")
        increment_type = _increment_column_type(freshness_column_info)
        quoted_freshness_column = self._escape_identifier_percent(quoted_freshness_column)
        aggregates = [
            f"COUNT(*) AS {INCREMENT_ROW_COUNT}",
            f"{self._latest_watermark_value(quoted_freshness_column, increment_type)} "
            f"AS {INCREMENT_WATERMARK}",
        ]
        aliases: list[tuple[str, str, str | None]] = []
        for index, column in enumerate(columns):
            name = column["name"]
            quoted_column = self._escape_identifier_percent(self._quote_column(name))
            null_alias = INCREMENT_NULL_COUNT_ALIAS.format(index)
            aggregates.append(f"COUNT(*) - COUNT({quoted_column}) AS {null_alias}")
            mean_alias = None
            if is_numeric_type(column.get("type")):
                mean_alias = INCREMENT_MEAN_ALIAS.format(index)
                aggregates.append(f"AVG({quoted_column}) AS {mean_alias}")
            aliases.append((name, null_alias, mean_alias))

        placeholder = self._watermark_placeholder(increment_type)
        upper_placeholder = self._watermark_placeholder(increment_type, upper=True)
        quoted_table = self._escape_identifier_percent(self._quote_listed_table(table))
        sql = (
            f"SELECT {', '.join(aggregates)} FROM {quoted_table} "
            f"WHERE {quoted_freshness_column} > {placeholder} "
            f"AND {quoted_freshness_column} <= {upper_placeholder}"
        )
        row = self._fetch_one(
            sql,
            (
                self._increment_watermark_parameter(after, freshness_type),
                self._increment_watermark_parameter(
                    datetime.now(timezone.utc) + INCREMENT_FUTURE_TOLERANCE, freshness_type
                ),
            ),
        )
        row_count = int(row.get(INCREMENT_ROW_COUNT) or 0)
        stats: dict[str, dict[str, int | float | None]] = {}
        for name, null_alias, mean_alias in aliases:
            raw_mean = row.get(mean_alias) if mean_alias else None
            stats[name] = {
                STAT_NULL_COUNT: int(row.get(null_alias) or 0),
                STAT_MEAN: float(raw_mean) if raw_mean is not None else None,
            }
        return IncrementStats(
            row_count=row_count,
            columns=stats,
            watermark=row.get(INCREMENT_WATERMARK),
        )

    def _increment_watermark_parameter(
        self, watermark: date | datetime | str, data_type: object
    ) -> date | datetime | str:
        """Match the bound value type to a column while preserving UTC meaning."""
        if isinstance(watermark, str):
            return watermark
        normalized = str(data_type or "").strip().lower()
        if normalized == "date":
            if isinstance(watermark, date) and not isinstance(watermark, datetime):
                return watermark
            return watermark.date()
        if _has_time_zone(normalized):
            return watermark
        return watermark.replace(tzinfo=None)

    def _latest_watermark_value(self, quoted_column: str, data_type: object) -> str:
        """Preserve timestamp digits drivers cannot represent in ``datetime``."""
        expression = f"MAX({quoted_column})"
        if _has_submicrosecond_precision(data_type):
            return f"CAST({expression} AS VARCHAR)"
        return self._latest_value(quoted_column)

    def _watermark_placeholder(self, data_type: object, *, upper: bool = False) -> str:
        """Return a comparison placeholder compatible with the native column type."""
        placeholder = self._parameter_placeholder(upper=upper)
        normalized = str(data_type or "").strip().upper()
        if normalized == "TIMESTAMP_NS":
            return f"CAST({placeholder} AS TIMESTAMP_NS)"
        precision = re.fullmatch(
            r"(TIMESTAMP(?:_(?:NTZ|LTZ|TZ))?)\s*\(\s*(\d+)\s*\)",
            normalized,
        )
        if precision and int(precision.group(2)) > 6:
            return f"CAST({placeholder} AS {precision.group(1)}({precision.group(2)}))"
        return placeholder

    def _parameter_placeholder(self, *, upper: bool = False) -> str:
        """Placeholder for one bound freshness value in this connector's SQL."""
        return "%s"

    def _escape_identifier_percent(self, identifier: str) -> str:
        """Escape percent signs only for drivers that parse percent placeholders."""
        if self._parameter_placeholder() == "%s":
            return identifier.replace("%", "%%")
        return identifier


    @abstractmethod
    def get_last_modified(self, table: str) -> datetime | None:
        """Return the last known modification time for a table, or None."""
        ...

    def namespace(self) -> RelationNamespace:
        """Where `list_tables` looks, so a dbt relation can be matched to it (#68)."""
        return UNKNOWN_NAMESPACE

    # Whether `get_last_modified` is the time of the last write. A connector
    # whose metadata is a maintenance time or a cached value says False, and
    # freshness reads a load-time column first (#139).
    METADATA_IS_LAST_WRITE = True

    def get_latest_timestamp(
        self, table: str, column: str, data_type: object = None
    ) -> Any:
        """Return ``MAX(column)`` of ``table`` as the driver returns it, in one query.

        Freshness reads it from a load-time column such as ``updated_at`` when
        the warehouse has no usable last-modified time (#87).
        """
        row = self._fetch_one(
            f"SELECT {self._latest_watermark_value(self._quote_column(column), data_type)} "
            f"AS {_LATEST_ALIAS} "
            f"FROM {self._quote_listed_table(table)}"
        )
        return row[_LATEST_ALIAS]

    def get_latest_increment_timestamp(
        self, table: str, column: str, data_type: object
    ) -> Any:
        """Find the latest eligible cursor without allowing future rows to poison the seed."""
        quoted = self._escape_identifier_percent(self._quote_column(column))
        table_name = self._escape_identifier_percent(self._quote_listed_table(table))
        bound = self._increment_watermark_parameter(
            datetime.now(timezone.utc) + INCREMENT_FUTURE_TOLERANCE, data_type
        )
        row = self._fetch_one(
            f"SELECT {self._latest_watermark_value(quoted, data_type)} AS {_LATEST_ALIAS} "
            f"FROM {table_name} WHERE {quoted} <= {self._watermark_placeholder(data_type)}",
            (bound,),
        )
        return row[_LATEST_ALIAS]

    def _latest_value(self, quoted_column: str) -> str:
        """SQL for a column's latest value; a dialect may convert its type here."""
        return f"MAX({quoted_column})"

    def _quote_listed_table(self, table: str) -> str:
        """``table`` as `list_tables` returned it: one name, quoted whole.

        Profiling quotes names this way, so a table called ``events.v2`` stays
        one table; connectors that qualify their names add the defaults.
        """
        return self._quote_identifier(table)

    # ------------------------------------------------------------------
    # Reconcile (`scherlok reconcile`): compare an output table with its
    # input. The SQL below is shared and plain ANSI. Each connector quotes
    # identifiers in its own dialect (`_quote_identifier`), so a name is never
    # interpolated raw, and runs the query (`_fetch_one`). Every query returns
    # counts or totals; none reads a key value back.
    # ------------------------------------------------------------------

    def _quote_identifier(self, identifier: str) -> str:
        """Return one identifier quoted in this connector's SQL dialect."""
        raise NotImplementedError(f"{type(self).__name__} does not support reconcile")

    def _fetch_one(
        self, sql: str, parameters: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Run ``sql`` and return its single row keyed by lower-case column alias."""
        raise NotImplementedError(f"{type(self).__name__} does not support reconcile")

    def _table_name_parts(self, table: str) -> list[str]:
        """The parts of ``table`` to quote; connectors may prepend their defaults."""
        return split_table_name(table, self.MAX_TABLE_NAME_PARTS)

    def _quote_table(self, table: str) -> str:
        """Return ``table`` (optionally dot-qualified) as quoted SQL identifiers."""
        return self._quote_name_parts(self._table_name_parts(table))

    def _quote_name_parts(self, parts: Iterable[str]) -> str:
        """Return ``parts`` as one dot-qualified name, each part quoted on its own."""
        return TABLE_NAME_SEPARATOR.join(self._quote_identifier(part) for part in parts)

    def _quote_column(self, column: str) -> str:
        """Return ``column`` as a quoted SQL identifier."""
        return self._quote_identifier(column)

    def get_key_stats(self, table: str, key_columns: Sequence[str] = ()) -> dict[str, int | None]:
        """Count the rows of ``table`` and, with ``key_columns``, how its key repeats.

        Returns ``row_count``; with key columns also ``null_keys`` (rows with a
        NULL in any key column, which can't match anything), ``distinct_keys``,
        ``duplicate_keys`` (key values on more than one row) and
        ``duplicate_rows`` (rows beyond the first for each key). Without key
        columns those four are None. One query per call.
        """
        quoted_table = self._quote_table(table)
        if not key_columns:
            row = self._fetch_one(f"SELECT COUNT(*) AS {_TABLE_ROWS} FROM {quoted_table}")
            return {ROW_COUNT: int(row[_TABLE_ROWS]), **dict.fromkeys(KEY_STATS[1:])}

        keys = [self._quote_column(column) for column in key_columns]
        key_list = ", ".join(keys)
        keys_present = " AND ".join(f"{key} IS NOT NULL" for key in keys)
        row = self._fetch_one(
            f"SELECT r.{_TABLE_ROWS}, g.{DISTINCT_KEYS}, g.{DUPLICATE_KEYS}, g.{_KEYED_ROWS} "
            f"FROM (SELECT COUNT(*) AS {_TABLE_ROWS} FROM {quoted_table}) AS r "
            "CROSS JOIN ("
            f"SELECT COUNT(*) AS {DISTINCT_KEYS}, "
            f"COALESCE(SUM(CASE WHEN k.{_KEY_ROWS} > 1 THEN 1 ELSE 0 END), 0) AS {DUPLICATE_KEYS}, "
            f"COALESCE(SUM(k.{_KEY_ROWS}), 0) AS {_KEYED_ROWS} "
            f"FROM (SELECT COUNT(*) AS {_KEY_ROWS} FROM {quoted_table} "
            f"WHERE {keys_present} GROUP BY {key_list}) AS k"
            ") AS g"
        )
        row_count = int(row[_TABLE_ROWS])
        distinct_keys = int(row[DISTINCT_KEYS])
        keyed_rows = int(row[_KEYED_ROWS])
        return {
            ROW_COUNT: row_count,
            NULL_KEYS: row_count - keyed_rows,
            DISTINCT_KEYS: distinct_keys,
            DUPLICATE_KEYS: int(row[DUPLICATE_KEYS]),
            DUPLICATE_ROWS: keyed_rows - distinct_keys,
        }

    def get_column_sums(self, table: str, columns: Sequence[str]) -> dict[str, Any]:
        """Return ``{column: SUM(column)}`` for ``table``, in one query.

        Values are what the driver returns (int, float or Decimal), or None
        when a column has no non-NULL value.
        """
        if not columns:
            return {}
        sums = ", ".join(
            f"SUM({self._quote_column(column)}) AS {_SUM_ALIAS.format(index)}"
            for index, column in enumerate(columns)
        )
        row = self._fetch_one(f"SELECT {sums} FROM {self._quote_table(table)}")
        return {column: row[_SUM_ALIAS.format(index)] for index, column in enumerate(columns)}

    def count_unmatched_keys(self, table: str, other_table: str, key_columns: Sequence[str]) -> int:
        """Count the distinct keys of ``table`` that ``other_table`` doesn't have.

        An anti-join on every key column. Keys with a NULL part are left out,
        since NULL never equals anything.
        """
        if not key_columns:
            raise ValueError("count_unmatched_keys needs at least one key column.")
        keys = [self._quote_column(column) for column in key_columns]
        selected = ", ".join(f"s.{key}" for key in keys)
        keys_present = " AND ".join(f"s.{key} IS NOT NULL" for key in keys)
        matches = " AND ".join(f"o.{key} = s.{key}" for key in keys)
        row = self._fetch_one(
            f"SELECT COUNT(*) AS {_UNMATCHED_KEYS} FROM ("
            f"SELECT DISTINCT {selected} FROM {self._quote_table(table)} AS s "
            f"WHERE {keys_present} AND NOT EXISTS "
            f"(SELECT 1 FROM {self._quote_table(other_table)} AS o WHERE {matches})"
            ") AS u"
        )
        return int(row[_UNMATCHED_KEYS])


def _has_time_zone(data_type: str) -> bool:
    normalized = re.sub(r"\s*\(\s*\d+\s*\)\s*$", "", data_type.strip().lower())
    return (
        "with time zone" in normalized
        or normalized.endswith("timestamptz")
        or normalized.endswith("_ltz")
        or normalized.endswith("_tz")
    )


def _increment_column_type(column: dict) -> object:
    """Include timestamp precision for increment SQL without changing schema types."""
    data_type = column.get("type")
    precision = column.get(DATETIME_PRECISION)
    if (
        isinstance(data_type, str)
        and data_type.strip().lower().startswith("timestamp")
        and precision is not None
    ):
        return f"{data_type}({int(precision)})"
    return data_type


def _has_submicrosecond_precision(data_type: object) -> bool:
    normalized = str(data_type or "").strip().lower()
    if "timestamp_ns" in normalized:
        return True
    precision = re.search(r"\((\d+)\)", normalized)
    return precision is not None and int(precision.group(1)) > 6
