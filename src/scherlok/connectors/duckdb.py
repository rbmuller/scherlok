"""DuckDB connector using duckdb."""

import os
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any
from urllib.parse import unquote, urlparse

try:
    import duckdb
except ImportError as exc:
    raise ImportError(
        "duckdb is required for the DuckDB connector. Install it with: pip install scherlok[duckdb]"
    ) from exc

from scherlok.connectors.base import (
    STAT_DISTINCT_COUNT,
    STAT_DISTINCT_COUNT_ALIAS,
    STAT_MEAN,
    STAT_MEAN_ALIAS,
    STAT_NULL_COUNT,
    STAT_NULL_COUNT_ALIAS,
    STAT_STDDEV,
    STAT_STDDEV_ALIAS,
    TABLE_STATS_CHUNK_SIZE,
    BaseConnector,
    IncrementStats,
    RelationNamespace,
    quote_ansi_identifier,
)
from scherlok.connectors.duckdb_url import MAIN_SCHEMA, SCHEMA_PATH_MARKER
from scherlok.connectors.motherduck import MD_PREFIX, motherduck_path

TOKEN_ENV = "motherduck_token"

# A TIMESTAMPTZ value needs pytz to reach Python, which Scherlok doesn't
# install; cast to TIMESTAMP in a UTC session, it arrives as UTC wall time.
SET_UTC_SESSION_SQL = "SET TimeZone = 'UTC'"
NUMERIC_DATA_TYPES = {
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
    "BIGNUM",
    "FLOAT",
    "REAL",
    "DOUBLE",
    "DECIMAL",
}


class DuckDBConnector(BaseConnector):
    """Connector for local DuckDB and MotherDuck databases."""

    PARAMETER_PLACEHOLDER = "?"

    def __init__(self, connection_string: str) -> None:
        super().__init__(connection_string)
        self._conn: Any = None
        _, marker, schema = urlparse(connection_string).path.rpartition(SCHEMA_PATH_MARKER)
        self._schema = unquote(schema) if marker else None

    @property
    def schema(self) -> str:
        return self._schema or MAIN_SCHEMA

    def connect(self) -> bool:
        """Validate and establish connection to DuckDB."""
        try:
            path = self._database_path()
        except ValueError as exc:
            self._last_error = str(exc)
            return False

        token = ""
        if path.startswith(MD_PREFIX):
            token = os.getenv(TOKEN_ENV, "").strip()
            if not token:
                self._last_error = f"Set {TOKEN_ENV} in the environment."
                return False
            # Only expose the selected database to information_schema.
            path += "?attach_mode=single"
        try:
            self._conn = duckdb.connect(path)
            return True
        except duckdb.Error as exc:
            message = str(exc)
            if token:
                message = message.replace(token, "").strip() or f"Check {TOKEN_ENV} and access."
            self._last_error = self._classify_error(message)
            return False

    def close(self) -> None:
        """Release the DuckDB connection so another writer can open the file."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _database_path(self) -> str:
        """Return the DuckDB database path from a duckdb:// connection string."""
        parsed = urlparse(self.connection_string)
        if parsed.scheme == "duckdb" and (
            parsed.netloc.lower().startswith(MD_PREFIX)
            or parsed.path.lower().startswith("/" + MD_PREFIX)
        ):
            url = self.connection_string
            if not parsed.query and not parsed.fragment and SCHEMA_PATH_MARKER in parsed.path:
                url = url.rsplit(SCHEMA_PATH_MARKER, 1)[0]
            path = motherduck_path(url)
            if not path:
                raise ValueError(
                    "MotherDuck names allow only ASCII letters, digits, underscores and hyphens. "
                    f"Set {TOKEN_ENV} in the environment only."
                )
            return path
        path, marker, _ = parsed.path.rpartition(SCHEMA_PATH_MARKER)
        path = path if marker else parsed.path
        if parsed.netloc == ":memory:" or path == "/:memory:":
            return ":memory:"
        if parsed.scheme == "duckdb" and parsed.netloc:
            raise ValueError(
                "Invalid duckdb URL. "
                "Use 'duckdb:///path/to/file.db' or 'duckdb:///:memory:'."
            )
        return unquote(path)

    @staticmethod
    def _classify_error(message: str) -> str:
        """Map DuckDB error text to a short, actionable hint."""
        msg = message.strip()
        lowered = msg.lower()
        if "permission denied" in lowered:
            return "permission denied — check database file permissions"
        if "database lock" in lowered or "conflicting lock" in lowered:
            return "database is locked — close other DuckDB connections and retry"
        if "no such file" in lowered or "does not exist" in lowered:
            return "database path does not exist — check the path in your connection string"
        first_line = msg.splitlines()[0] if msg else "unknown error"
        return first_line

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Quote a DuckDB identifier."""
        return quote_ansi_identifier(identifier)

    def _fetch_one(
        self, sql: str, parameters: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Run ``sql`` and return its single row keyed by column alias."""
        cursor = (
            self._conn.execute(sql, parameters)
            if parameters is not None
            else self._conn.execute(sql)
        )
        names = [description[0] for description in cursor.description]
        return dict(zip(names, cursor.fetchone(), strict=True))

    def namespace(self) -> RelationNamespace:
        """The selected schema. The database is left unknown: dbt-duckdb names it
        after the file or an attach alias, which the path alone can't tell."""
        return RelationNamespace(schema=self.schema)

    def list_tables(self) -> list[str]:
        """List all tables and views in the selected schema."""
        rows = self._conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = ? AND table_type IN ('BASE TABLE', 'VIEW') "
            "ORDER BY table_name",
            [self.schema],
        ).fetchall()
        return [row[0] for row in rows]

    def get_row_count(self, table: str) -> int:
        """Return exact row count for a table."""
        quoted_table = self._quote_listed_table(table)
        row = self._conn.execute(f"SELECT COUNT(*) AS cnt FROM {quoted_table}").fetchone()
        return int(row[0])

    def get_columns(self, table: str) -> list[dict]:
        """Return column metadata from information_schema."""
        rows = self._conn.execute(
            "SELECT column_name, data_type, is_nullable "
            "FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            (self.schema, table),
        ).fetchall()
        return [
            {
                "name": row[0],
                "type": row[1],
                "nullable": row[2] == "YES",
            }
            for row in rows
        ]

    def get_column_stats(self, table: str, column: str) -> dict:
        """Calculate statistics for a numeric or text column."""
        stats: dict[str, Any] = {}
        quoted_table = self._quote_listed_table(table)
        quoted_column = self._quote_identifier(column)

        row = self._conn.execute(
            f"SELECT "
            f"  COUNT(*) - COUNT({quoted_column}) AS {STAT_NULL_COUNT}, "
            f"  COUNT(DISTINCT {quoted_column}) AS {STAT_DISTINCT_COUNT} "
            f"FROM {quoted_table}"
        ).fetchone()
        stats[STAT_NULL_COUNT] = int(row[0] or 0)
        stats[STAT_DISTINCT_COUNT] = int(row[1] or 0)

        try:
            num_row = self._conn.execute(
                f"SELECT "
                f"  AVG({quoted_column}) AS {STAT_MEAN}, "
                f"  STDDEV_SAMP({quoted_column}) AS {STAT_STDDEV} "
                f"FROM {quoted_table}"
            ).fetchone()
            stats[STAT_MEAN] = float(num_row[0]) if num_row[0] is not None else None
            stats[STAT_STDDEV] = float(num_row[1]) if num_row[1] is not None else None
        except duckdb.Error:
            stats[STAT_MEAN] = None
            stats[STAT_STDDEV] = None

        return stats

    def get_table_stats(
        self,
        table: str,
        columns: Sequence[dict],
        *,
        freshness_column: str | None = None,
        after: date | datetime | str | None = None,
        until: datetime | None = None,
    ) -> dict[str, dict] | IncrementStats:
        """Calculate column statistics in one query per chunk of columns."""
        if freshness_column is not None or after is not None or until is not None:
            self._conn.execute(SET_UTC_SESSION_SQL)
            return BaseConnector.get_table_stats(
                self,
                table,
                columns,
                freshness_column=freshness_column,
                after=after,
                until=until,
            )
        result: dict[str, dict] = {}
        quoted_table = self._quote_listed_table(table)

        for start in range(0, len(columns), TABLE_STATS_CHUNK_SIZE):
            chunk = columns[start : start + TABLE_STATS_CHUNK_SIZE]
            aggregates: list[str] = []
            aliases: list[tuple[str, str, str, str | None, str | None]] = []

            for index, column in enumerate(chunk):
                name = column["name"]
                quoted_column = self._quote_identifier(name)
                null_alias = STAT_NULL_COUNT_ALIAS.format(index)
                distinct_alias = STAT_DISTINCT_COUNT_ALIAS.format(index)
                aggregates.extend(
                    [
                        f"COUNT(*) - COUNT({quoted_column}) AS {null_alias}",
                        f"COUNT(DISTINCT {quoted_column}) AS {distinct_alias}",
                    ]
                )
                mean_alias = stddev_alias = None
                data_type = str(column.get("type", "")).strip().upper()
                base_type = data_type.split("(", 1)[0].strip()
                if "[" not in data_type and base_type in NUMERIC_DATA_TYPES:
                    mean_alias = STAT_MEAN_ALIAS.format(index)
                    stddev_alias = STAT_STDDEV_ALIAS.format(index)
                    aggregates.extend(
                        [
                            f"AVG({quoted_column}) AS {mean_alias}",
                            f"STDDEV_SAMP({quoted_column}) AS {stddev_alias}",
                        ]
                    )
                aliases.append((name, null_alias, distinct_alias, mean_alias, stddev_alias))

            try:
                row = self._fetch_one(f"SELECT {', '.join(aggregates)} FROM {quoted_table}")
            except duckdb.Error:
                # One unsupported or exceptional aggregate must not discard
                # the other columns in the chunk. The single-column path
                # already preserves counts when a numeric moment fails.
                for name, *_ in aliases:
                    result[name] = self.get_column_stats(table, name)
                continue
            for name, null_alias, distinct_alias, mean_alias, stddev_alias in aliases:
                result[name] = {
                    STAT_NULL_COUNT: int(row[null_alias] or 0),
                    STAT_DISTINCT_COUNT: int(row[distinct_alias] or 0),
                    STAT_MEAN: (
                        float(row[mean_alias])
                        if mean_alias and row[mean_alias] is not None
                        else None
                    ),
                    STAT_STDDEV: (
                        float(row[stddev_alias])
                        if stddev_alias and row[stddev_alias] is not None
                        else None
                    ),
                }

        return result

    def _quote_listed_table(self, table: str) -> str:
        return self._quote_name_parts((self.schema, table))

    def _table_name_parts(self, table: str) -> list[str]:
        parts = super()._table_name_parts(table)
        return [self.schema, *parts] if len(parts) == 1 else parts

    def _parameter_placeholder(self, index: int = 0) -> str:
        return self.PARAMETER_PLACEHOLDER

    def _default_schema(self) -> str:
        return self.schema

    def _catalog_match(self, field: str, placeholder: str) -> str:
        """DuckDB resolves names without regard to case, so the catalog lookup does too."""
        return f"LOWER({field}) = LOWER({placeholder})"

    def _watermark_placeholder(self, data_type: object, *, index: int = 0) -> str:
        if str(data_type or "").strip().upper() == "TIMESTAMP_NS":
            return "CAST(? AS TIMESTAMP_NS)"
        return super()._watermark_placeholder(data_type, index=index)

    def get_latest_timestamp(self, table: str, column: str, data_type: object = None) -> Any:
        """``MAX(column)`` as a UTC timestamp without time zone; a DATE becomes its midnight."""
        self._conn.execute(SET_UTC_SESSION_SQL)
        return super().get_latest_timestamp(table, column, data_type)

    def get_latest_increment_timestamp(
        self, table: str, column: str, data_type: object, until: datetime
    ) -> Any:
        self._conn.execute(SET_UTC_SESSION_SQL)
        return super().get_latest_increment_timestamp(table, column, data_type, until)

    def _latest_value(self, quoted_column: str) -> str:
        return f"CAST(MAX({quoted_column}) AS TIMESTAMP)"

    def get_last_modified(self, table: str) -> datetime | None:
        """Return None because DuckDB does not track per-table modification time."""
        return None
