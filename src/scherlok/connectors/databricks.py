"""Databricks SQL connector for Unity Catalog tables."""

import os
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from urllib.parse import parse_qs, urlsplit

from scherlok.connectors.base import BaseConnector, RelationNamespace


class DatabricksConnector(BaseConnector):
    """Connect to a Unity Catalog schema using the Databricks SQL driver."""

    METADATA_IS_LAST_WRITE = True

    def __init__(self, connection_string: str) -> None:
        super().__init__(connection_string)
        url = urlsplit(connection_string)
        if url.username or url.password or url.path not in ("", "/") or url.fragment:
            raise ValueError("Databricks URLs must not contain credentials, paths or fragments")
        query = parse_qs(url.query)
        self._host = url.hostname or ""
        self._http_path = query.get("http_path", [""])[0]
        self._catalog = query.get("catalog", [""])[0]
        self._schema = query.get("schema", [""])[0]
        if not all((self._host, self._http_path, self._catalog, self._schema)):
            raise ValueError("Use databricks://workspace?http_path=...&catalog=...&schema=...")
        self._conn: Any = None

    def connect(self) -> bool:
        """Open a SQL warehouse connection using DATABRICKS_TOKEN."""
        token = os.environ.get("DATABRICKS_TOKEN")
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
            )
            return True
        except Exception as exc:
            self._last_error = str(exc).replace(token, "[redacted]").splitlines()[0]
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
        col = self._quote_identifier(column)
        table_sql = self._quote_listed_table(table)
        row = self._fetch_one(
            f"SELECT COUNT(*) - COUNT({col}) AS null_count, "
            f"COUNT(DISTINCT {col}) AS distinct_count "
            f"FROM {table_sql}"
        )
        result = {
            "null_count": int(row["null_count"]),
            "distinct_count": int(row["distinct_count"]),
            "mean": None,
            "stddev": None,
        }
        try:
            numeric = self._fetch_one(
                f"SELECT AVG({col}) AS mean, STDDEV_SAMP({col}) AS stddev FROM {table_sql}"
            )
            result.update(
                {key: float(value) if value is not None else None for key, value in numeric.items()}
            )
        except Exception:
            pass
        return result

    def get_last_modified(self, table: str) -> datetime | None:
        """Prefer the latest Delta commit; fall back to catalog last_altered."""
        try:
            rows = self._query(f"DESCRIBE HISTORY {self._quote_listed_table(table)} LIMIT 1")
            if rows and rows[0].get("timestamp") is not None:
                return self._timestamp(rows[0]["timestamp"])
        except Exception:
            pass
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
