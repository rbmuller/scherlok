"""Databricks SQL connector for Unity Catalog tables."""

import logging
import os
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any
from urllib.parse import parse_qs, urlsplit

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
    is_numeric_type,
)

logger = logging.getLogger(__name__)

DATABRICKS_SCHEME = "databricks"
DATABRICKS_TOKEN_ENV = "DATABRICKS_TOKEN"
CATALOG_PARAM = "catalog"
SCHEMA_PARAM = "schema"
HTTP_PATH_PARAM = "http_path"
REDACTED = "[redacted]"
DELTA_WRITE_OPERATIONS = frozenset({
    "WRITE", "MERGE", "UPDATE", "DELETE", "STREAMING UPDATE", "COPY INTO",
    "CREATE TABLE AS SELECT", "REPLACE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT",
    "TRUNCATE", "RESTORE",
})


def _redact(message: str, token: str | None) -> str:
    return message.replace(token, REDACTED) if token else message


class DatabricksConnector(BaseConnector):
    """Connect to a Unity Catalog schema using the Databricks SQL driver."""

    METADATA_IS_LAST_WRITE = False

    def __init__(self, connection_string: str) -> None:
        super().__init__(connection_string)
        url = urlsplit(connection_string)
        if url.username or url.password or url.path not in ("", "/") or url.fragment:
            raise ValueError("Databricks URLs must not contain credentials, paths or fragments")
        query = parse_qs(url.query)
        self._host = url.hostname or ""
        self._http_path = query.get(HTTP_PATH_PARAM, [""])[0]
        self._catalog = query.get(CATALOG_PARAM, [""])[0]
        self._schema = query.get(SCHEMA_PARAM, [""])[0]
        if not all((self._host, self._http_path, self._catalog, self._schema)):
            raise ValueError("Use databricks://workspace?http_path=...&catalog=...&schema=...")
        self._conn: Any = None

    def connect(self) -> bool:
        """Open a SQL warehouse connection using DATABRICKS_TOKEN."""
        token = os.environ.get(DATABRICKS_TOKEN_ENV)
        if not token:
            self._last_error = "Set DATABRICKS_TOKEN to a Databricks personal access token"
            return False
        try:
            from databricks import sql
        except ImportError:
            self._last_error = "Install the driver with pip install scherlok[databricks]"
            return False
        try:
            self._conn = sql.connect(
                server_hostname=self._host,
                http_path=self._http_path,
                access_token=token,
                catalog=self._catalog,
                schema=self._schema,
                use_inline_params=False,
                session_configuration={"timezone": "UTC"},
            )
            return True
        except Exception as exc:
            self._last_error = _redact(str(exc), token).partition("\n")[0]
            return False

    def close(self) -> None:
        """Release the SQL connection."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict]:
        cursor = self._conn.cursor()
        try:
            cursor.execute(sql, params) if params is not None else cursor.execute(sql)
            names = [col[0].lower() for col in cursor.description]
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def _fetch_one(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any]:
        return self._query(sql, parameters)[0]

    def _parameter_placeholder(self, index: int = 0) -> str:
        return "?"

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        return "`" + identifier.replace("`", "``") + "`"

    def _catalog_match(self, field: str, placeholder: str) -> str:
        return f"LOWER({field}) = LOWER({placeholder})"

    def _default_schema(self) -> str:
        return self._schema

    def _table_name_parts(self, table: str) -> list[str]:
        parts = super()._table_name_parts(table)
        return [*([self._catalog, self._schema][: 3 - len(parts)]), *parts]

    def _quote_listed_table(self, table: str) -> str:
        return self._quote_name_parts((self._catalog, self._schema, table))

    def _column_lookup(self, table: str, column: str) -> tuple[str, str, str, str]:
        catalog, schema, name = self._table_name_parts(table)
        return f"{self._quote_identifier(catalog)}.information_schema.columns", schema, name, column

    def namespace(self) -> RelationNamespace:
        return RelationNamespace(database=self._catalog, schema=self._schema)

    def _metadata(self, view: str) -> str:
        return f"{self._quote_identifier(self._catalog)}.information_schema.{view}"

    def list_tables(self) -> list[str]:
        rows = self._query(
            f"SELECT table_name FROM {self._metadata('tables')} "
            "WHERE table_catalog = ? AND table_schema = ? "
            "AND table_type IN ('MANAGED', 'EXTERNAL', 'VIEW', 'BASE TABLE', "
            "'MATERIALIZED_VIEW', 'STREAMING_TABLE') ORDER BY table_name",
            (self._catalog.lower(), self._schema.lower()),
        )
        return [row["table_name"] for row in rows]

    def get_row_count(self, table: str) -> int:
        return int(
            self._fetch_one(f"SELECT COUNT(*) AS cnt FROM {self._quote_listed_table(table)}")["cnt"]
        )

    def get_columns(self, table: str) -> list[dict]:
        rows = self._query(
            f"SELECT column_name, data_type, is_nullable FROM {self._metadata('columns')} "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            (self._catalog.lower(), self._schema.lower(), table.lower()),
        )
        return [
            {
                "name": r["column_name"],
                "type": r["data_type"],
                "nullable": r["is_nullable"] == "YES",
            }
            for r in rows
        ]

    def get_column_stats(self, table: str, column: str) -> dict:
        metadata = next((item for item in self.get_columns(table) if item["name"] == column), None)
        if metadata is None:
            raise ValueError(f"Unknown column: {column}")
        return self.get_table_stats(table, [metadata])[column]

    def get_table_stats(
        self,
        table: str,
        columns: Sequence[dict],
        *,
        freshness_column: str | None = None,
        after: date | datetime | str | None = None,
        until: datetime | None = None,
    ) -> dict[str, dict] | IncrementStats:
        if freshness_column is not None or after is not None or until is not None:
            return super().get_table_stats(
                table, columns, freshness_column=freshness_column, after=after, until=until
            )
        result: dict[str, dict] = {}
        table_sql = self._quote_listed_table(table)
        for start in range(0, len(columns), TABLE_STATS_CHUNK_SIZE):
            aggregates: list[str] = []
            aliases: list[tuple[str, str, str, str | None, str | None]] = []
            for index, column in enumerate(columns[start : start + TABLE_STATS_CHUNK_SIZE]):
                name = column["name"]
                col = self._quote_identifier(name)
                null_alias = STAT_NULL_COUNT_ALIAS.format(index)
                distinct_alias = STAT_DISTINCT_COUNT_ALIAS.format(index)
                aggregates.extend([
                    f"COUNT(*) - COUNT({col}) AS {null_alias}",
                    f"COUNT(DISTINCT {col}) AS {distinct_alias}",
                ])
                mean_alias = stddev_alias = None
                if is_numeric_type(column.get("type")):
                    mean_alias = STAT_MEAN_ALIAS.format(index)
                    stddev_alias = STAT_STDDEV_ALIAS.format(index)
                    aggregates.extend([
                        f"AVG({col}) AS {mean_alias}",
                        f"STDDEV_SAMP({col}) AS {stddev_alias}",
                    ])
                aliases.append((name, null_alias, distinct_alias, mean_alias, stddev_alias))
            row = self._fetch_one(f"SELECT {', '.join(aggregates)} FROM {table_sql}")
            for name, null_alias, distinct_alias, mean_alias, stddev_alias in aliases:
                mean = row.get(mean_alias) if mean_alias else None
                stddev = row.get(stddev_alias) if stddev_alias else None
                result[name] = {
                    STAT_NULL_COUNT: int(row[null_alias] or 0),
                    STAT_DISTINCT_COUNT: int(row[distinct_alias] or 0),
                    STAT_MEAN: float(mean) if mean is not None else None,
                    STAT_STDDEV: float(stddev) if stddev is not None else None,
                }
        return result

    def get_last_modified(self, table: str) -> datetime | None:
        """Prefer the latest Delta data write, falling back to catalog last_altered."""
        try:
            rows = self._query(f"DESCRIBE HISTORY {self._quote_listed_table(table)} LIMIT 20")
            for row in rows:
                if (
                    str(row.get("operation", "")).upper() in DELTA_WRITE_OPERATIONS
                    and row.get("timestamp")
                ):
                    return self._timestamp(row.get("timestamp"))
        except Exception as exc:
            message = _redact(str(exc), os.environ.get(DATABRICKS_TOKEN_ENV))
            logger.debug("Delta history unavailable for %s: %s", table, message)
        try:
            rows = self._query(
                f"SELECT last_altered FROM {self._metadata('tables')} "
                "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?",
                (self._catalog.lower(), self._schema.lower(), table.lower()),
            )
            return self._timestamp(rows[0]["last_altered"]) if rows else None
        except Exception:
            return None

    @staticmethod
    def _timestamp(value: Any) -> datetime | None:
        if value is None or isinstance(value, datetime):
            return value
        return datetime.fromisoformat(str(value))
