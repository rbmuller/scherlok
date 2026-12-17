"""Abstract base connector for database backends."""

import re
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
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
COLUMN_TYPE = "column_type"
# The catalog every dialect here has, and the fields that name one column in it.
_ANSI_COLUMNS_VIEW = "information_schema.columns"
_CATALOG_FIELDS = ("table_schema", "table_name", "column_name")
_PERCENT_PLACEHOLDER = "%s"
TABLE_STATS_CHUNK_SIZE = 50
INCREMENT_ROW_COUNT = "increment_row_count"
INCREMENT_WATERMARK = "increment_watermark"
# Name of the bound value at a position, for dialects with named parameters.
PARAMETER_NAME = "p{}"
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
class RowWindow:
    """The rows of one table to read: ``column`` in ``[since, until)``.

    The bounds are values a driver can bind (date, datetime, number or text),
    already matched to the column's type. Without ``until`` the window is open.
    """

    column: str
    since: Any
    until: Any = None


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
        until: datetime | None = None,
    ) -> dict[str, dict] | IncrementStats:
        """Return aggregate statistics for every named column in ``table``.

        The default preserves compatibility for connectors without a batched
        implementation. Connectors may override this to run one query per
        chunk of columns. With both ``freshness_column`` and ``after``, return
        one aggregate profile of rows strictly newer than ``after``.
        """
        if freshness_column is not None or after is not None or until is not None:
            if freshness_column is None or after is None or until is None:
                raise ValueError("freshness_column, after and until must be provided together")
            return self._get_increment_stats(table, columns, freshness_column, after, until)
        return {column["name"]: self.get_column_stats(table, column["name"]) for column in columns}

    def _get_increment_stats(
        self,
        table: str,
        columns: Sequence[dict],
        freshness_column: str,
        after: date | datetime | str,
        until: datetime,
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
        upper_placeholder = self._watermark_placeholder(increment_type, index=1)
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
                    until, freshness_type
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

    def _watermark_placeholder(self, data_type: object, *, index: int = 0) -> str:
        """Return a comparison placeholder compatible with the native column type."""
        placeholder = self._parameter_placeholder(index)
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

    def _parameter_placeholder(self, index: int = 0) -> str:
        """Placeholder for the bound value at position ``index`` in this connector's SQL."""
        return _PERCENT_PLACEHOLDER

    def _escape_identifier_percent(self, identifier: str) -> str:
        """Escape percent signs only for drivers that parse percent placeholders."""
        if self._parameter_placeholder() == _PERCENT_PLACEHOLDER:
            return identifier.replace("%", "%%")
        return identifier

    def window_parameter(self, value: Any, data_type: object) -> Any:
        """``value`` as this connector binds it against a column of ``data_type``.

        A datetime arrives aware, in UTC, and loses its zone for a column that
        has none, as a load-time watermark does.
        """
        if isinstance(value, datetime):
            return self._increment_watermark_parameter(value, data_type)
        return value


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
        self, table: str, column: str, data_type: object, until: datetime
    ) -> Any:
        """Find the latest eligible cursor without allowing future rows to poison the seed."""
        quoted = self._escape_identifier_percent(self._quote_column(column))
        table_name = self._escape_identifier_percent(self._quote_listed_table(table))
        bound = self._increment_watermark_parameter(
            until, data_type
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

    def get_column_type(self, table: str, column: str) -> str | None:
        """The declared type of ``column`` in ``table``, or None when there is no such column.

        ``table`` may be dot-qualified. The type comes from the catalog, so it
        is known for a table outside the connection's own schema, which
        `get_columns` doesn't list, and no row of the table is read.
        """
        view, *names = self._column_lookup(table, column)
        matches = " AND ".join(
            self._catalog_match(field, self._parameter_placeholder(index))
            for index, field in enumerate(_CATALOG_FIELDS)
        )
        row = self._fetch_one(
            f"SELECT MAX(data_type) AS {COLUMN_TYPE} FROM {view} WHERE {matches}", tuple(names)
        )
        return row[COLUMN_TYPE]

    def _column_lookup(self, table: str, column: str) -> tuple[str, str, str, str]:
        """The catalog view, then the schema, table and column names to look up in it."""
        parts = self._table_name_parts(table)
        schema = parts[-2] if len(parts) > 1 else self._default_schema()
        return _ANSI_COLUMNS_VIEW, schema, parts[-1], column

    def _default_schema(self) -> str:
        """The schema an unqualified table name resolves to."""
        raise NotImplementedError(f"{type(self).__name__} does not support a reconcile window")

    def _catalog_match(self, field: str, placeholder: str) -> str:
        """The condition matching a catalog ``field`` to a bound name; exact by default."""
        return f"{field} = {placeholder}"

    def get_key_stats(
        self,
        table: str,
        key_columns: Sequence[str] = (),
        window: RowWindow | None = None,
    ) -> dict[str, int | None]:
        """Count the rows of ``table`` and, with ``key_columns``, how its key repeats.

        Returns ``row_count``; with key columns also ``null_keys`` (rows with a
        NULL in any key column, which can't match anything), ``distinct_keys``,
        ``duplicate_keys`` (key values on more than one row) and
        ``duplicate_rows`` (rows beyond the first for each key). Without key
        columns those four are None. With a ``window`` only its rows are
        counted. One query per call.
        """
        statement = _Statement(self, window)
        quoted_table = statement.table(table)
        if not key_columns:
            row = self._fetch_one(
                f"SELECT COUNT(*) AS {_TABLE_ROWS} FROM {quoted_table}"
                f"{_where(statement.window(window))}",
                statement.parameters,
            )
            return {ROW_COUNT: int(row[_TABLE_ROWS]), **dict.fromkeys(KEY_STATS[1:])}

        # The window appears twice, so its values are bound in this order.
        all_rows = _where(statement.window(window))
        keys = [statement.column(column) for column in key_columns]
        key_list = ", ".join(keys)
        keyed_rows_filter = _where(
            " AND ".join(f"{key} IS NOT NULL" for key in keys), statement.window(window)
        )
        row = self._fetch_one(
            f"SELECT r.{_TABLE_ROWS}, g.{DISTINCT_KEYS}, g.{DUPLICATE_KEYS}, g.{_KEYED_ROWS} "
            f"FROM (SELECT COUNT(*) AS {_TABLE_ROWS} FROM {quoted_table}{all_rows}) AS r "
            "CROSS JOIN ("
            f"SELECT COUNT(*) AS {DISTINCT_KEYS}, "
            f"COALESCE(SUM(CASE WHEN k.{_KEY_ROWS} > 1 THEN 1 ELSE 0 END), 0) AS {DUPLICATE_KEYS}, "
            f"COALESCE(SUM(k.{_KEY_ROWS}), 0) AS {_KEYED_ROWS} "
            f"FROM (SELECT COUNT(*) AS {_KEY_ROWS} FROM {quoted_table}"
            f"{keyed_rows_filter} GROUP BY {key_list}) AS k"
            ") AS g",
            statement.parameters,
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

    def get_column_sums(
        self, table: str, columns: Sequence[str], window: RowWindow | None = None
    ) -> dict[str, Any]:
        """Return ``{column: SUM(column)}`` for ``table``, in one query.

        Values are what the driver returns (int, float or Decimal), or None
        when a column has no non-NULL value. With a ``window`` only its rows
        are summed.
        """
        if not columns:
            return {}
        statement = _Statement(self, window)
        sums = ", ".join(
            f"SUM({statement.column(column)}) AS {_SUM_ALIAS.format(index)}"
            for index, column in enumerate(columns)
        )
        row = self._fetch_one(
            f"SELECT {sums} FROM {statement.table(table)}{_where(statement.window(window))}",
            statement.parameters,
        )
        return {column: row[_SUM_ALIAS.format(index)] for index, column in enumerate(columns)}

    def count_unmatched_keys(
        self,
        table: str,
        other_table: str,
        key_columns: Sequence[str],
        window: RowWindow | None = None,
        other_window: RowWindow | None = None,
        other_key_columns: Sequence[str] | None = None,
    ) -> int:
        """Count the distinct keys of ``table`` that ``other_table`` doesn't have.

        An anti-join on every key column. Keys with a NULL part are left out,
        since NULL never equals anything. ``window`` limits the rows of
        ``table`` and ``other_window`` those of ``other_table``; both are
        needed for neither table to be read in full. ``other_key_columns``
        names the key in ``other_table``, column for column, when it differs.
        """
        if not key_columns:
            raise ValueError("count_unmatched_keys needs at least one key column.")
        other_columns = key_columns if other_key_columns is None else other_key_columns
        if len(other_columns) != len(key_columns):
            raise ValueError("The key has a different number of columns in each table.")
        statement = _Statement(self, window, other_window)
        keys = [statement.column(column) for column in key_columns]
        other_keys = [statement.column(column) for column in other_columns]
        selected = ", ".join(f"s.{key}" for key in keys)
        # The outer window comes first in the SQL, so its values are bound first.
        outer_rows = _all_of(
            " AND ".join(f"s.{key} IS NOT NULL" for key in keys), statement.window(window, "s.")
        )
        inner_rows = _all_of(
            " AND ".join(
                f"o.{other_key} = s.{key}" for key, other_key in zip(keys, other_keys, strict=True)
            ),
            statement.window(other_window, "o."),
        )
        row = self._fetch_one(
            f"SELECT COUNT(*) AS {_UNMATCHED_KEYS} FROM ("
            f"SELECT DISTINCT {selected} FROM {statement.table(table)} AS s "
            f"WHERE {outer_rows} AND NOT EXISTS "
            f"(SELECT 1 FROM {statement.table(other_table)} AS o WHERE {inner_rows})"
            ") AS u",
            statement.parameters,
        )
        return int(row[_UNMATCHED_KEYS])


class _Statement:
    """The names and bound values of one reconcile query.

    Values are collected in the order their placeholders are written, which is
    the order a positional driver binds them in. A driver that binds with
    ``%s`` also reads every other ``%`` in the SQL, so names are escaped
    whenever the query binds a value.
    """

    def __init__(self, connector: BaseConnector, *windows: RowWindow | None) -> None:
        self._connector = connector
        self._binds = any(window is not None for window in windows)
        self._values: list[Any] = []

    def table(self, table: str) -> str:
        return self._name(self._connector._quote_table(table))

    def column(self, column: str) -> str:
        return self._name(self._connector._quote_column(column))

    def window(self, window: RowWindow | None, qualifier: str = "") -> str:
        """The condition keeping the rows of ``window``; empty without one."""
        if window is None:
            return ""
        column = f"{qualifier}{self.column(window.column)}"
        condition = f"{column} >= {self._bind(window.since)}"
        if window.until is not None:
            condition += f" AND {column} < {self._bind(window.until)}"
        return condition

    @property
    def parameters(self) -> tuple[Any, ...] | None:
        """The bound values in placeholder order, or None when the query binds nothing."""
        return tuple(self._values) if self._values else None

    def _name(self, quoted: str) -> str:
        return self._connector._escape_identifier_percent(quoted) if self._binds else quoted

    def _bind(self, value: Any) -> str:
        self._values.append(value)
        return self._connector._parameter_placeholder(len(self._values) - 1)


def _all_of(*conditions: str) -> str:
    """The non-empty ``conditions`` joined with AND."""
    return " AND ".join(condition for condition in conditions if condition)


def _where(*conditions: str) -> str:
    """A WHERE clause for the non-empty ``conditions``, or nothing without any."""
    combined = _all_of(*conditions)
    return f" WHERE {combined}" if combined else ""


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
