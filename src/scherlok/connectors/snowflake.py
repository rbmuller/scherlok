"""Snowflake connector using snowflake-connector-python."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from scherlok.connectors.base import (
    DATETIME_PRECISION,
    TABLE_NAME_SEPARATOR,
    BaseConnector,
    RelationNamespace,
    _has_submicrosecond_precision,
    _has_time_zone,
    quote_ansi_identifier,
)

# Metadata of the connection's database, read by `list_tables`, `get_columns`
# and `get_last_modified`.
_TABLES_VIEW = "information_schema.tables"
_COLUMNS_VIEW = "information_schema.columns"


class SnowflakeConnector(BaseConnector):
    """Connector for Snowflake.

    Connection string format:
        snowflake://account/database/schema

    Requires snowflake-connector-python:
        pip install scherlok[snowflake]

    Authentication via environment variables:
        SNOWFLAKE_USER       — required
        SNOWFLAKE_PASSWORD   — required (or use private key auth)
        SNOWFLAKE_WAREHOUSE  — recommended (default warehouse)
        SNOWFLAKE_ROLE       — optional
    """

    def __init__(self, connection_string: str) -> None:
        super().__init__(connection_string)
        self._conn: Any = None
        self._account: str = ""
        self._database: str = ""
        self._schema: str = ""
        self._parse_connection_string()

    def _parse_connection_string(self) -> None:
        """Parse snowflake://account/database/schema into components."""
        path = self.connection_string.replace("snowflake://", "")
        parts = path.strip("/").split("/")
        if len(parts) < 3:
            raise ValueError(
                "Snowflake connection string must be: snowflake://account/database/schema"
            )
        self._account = parts[0]
        self._database = parts[1]
        self._schema = parts[2]

    def connect(self) -> bool:
        """Validate and establish connection to Snowflake."""
        import os

        try:
            import snowflake.connector
        except ImportError:
            self._last_error = (
                "snowflake-connector-python not installed\n"
                "  Hint: pip install scherlok[snowflake]"
            )
            return False

        user = os.environ.get("SNOWFLAKE_USER")
        password = os.environ.get("SNOWFLAKE_PASSWORD")
        if not user or not password:
            missing = []
            if not user:
                missing.append("SNOWFLAKE_USER")
            if not password:
                missing.append("SNOWFLAKE_PASSWORD")
            self._last_error = (
                f"missing required env var{'s' if len(missing) > 1 else ''}: {', '.join(missing)}\n"
                f"  Hint: export {missing[0]}=... (and SNOWFLAKE_WAREHOUSE/ROLE if needed)"
            )
            return False

        try:
            self._conn = snowflake.connector.connect(
                account=self._account,
                user=user,
                password=password,
                database=self._database,
                schema=self._schema,
                warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
                role=os.environ.get("SNOWFLAKE_ROLE"),
            )
            # Validate connection
            cur = self._conn.cursor()
            cur.execute("SELECT CURRENT_VERSION()")
            cur.fetchone()
            cur.close()
            return True
        except Exception as exc:
            self._last_error = self._classify_error(str(exc))
            return False

    @staticmethod
    def _classify_error(message: str) -> str:
        """Map Snowflake error text to a short, actionable hint."""
        msg = message.strip()
        lowered = msg.lower()
        if "incorrect username or password" in lowered or "authentication" in lowered:
            return (
                "authentication failed — check SNOWFLAKE_USER and SNOWFLAKE_PASSWORD\n"
                "  Hint: if your account has SSO/MFA, key-pair auth is required"
            )
        if "account" in lowered and ("not found" in lowered or "does not exist" in lowered):
            return (
                "account not found — check the connection string format\n"
                "  Hint: snowflake://<account>/<database>/<schema> "
                "(account looks like 'xy12345.us-east-1')"
            )
        if "warehouse" in lowered and ("not found" in lowered or "does not exist" in lowered):
            return (
                "warehouse not found — set SNOWFLAKE_WAREHOUSE to a valid warehouse\n"
                "  Hint: SHOW WAREHOUSES in Snowflake to list available ones"
            )
        if "database" in lowered and "does not exist" in lowered:
            return "database not found — check the database name in your connection string"
        first_line = msg.splitlines()[0] if msg else "unknown error"
        return first_line

    def _query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict]:
        """Execute a query and return results as list of dicts.

        ``params`` are bound to the ``%s`` placeholders of ``sql`` by the
        driver, which escapes them, so a value is never pasted into SQL.
        """
        cur = self._conn.cursor(dict_cursor=True) if hasattr(
            self._conn.cursor(), "dict_cursor"
        ) else self._conn.cursor()
        cur.execute(sql, params)
        cols = [c[0].lower() for c in cur.description]
        rows = [dict(zip(cols, row, strict=False)) for row in cur.fetchall()]
        cur.close()
        return rows

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Quote a Snowflake identifier, doubling any embedded double quote."""
        return quote_ansi_identifier(identifier)

    def _table_name_parts(self, table: str) -> list[str]:
        """``table`` in the connection's schema, ``schema.table`` or ``database.schema.table``.

        Every part is upper-cased, as the other queries of this connector do,
        so a quoted name resolves the way the unquoted name would.
        """
        parts = super()._table_name_parts(table)
        defaults = [self._database, self._schema][: self.MAX_TABLE_NAME_PARTS - len(parts)]
        return [part.upper() for part in [*defaults, *parts]]

    def _quote_column(self, column: str) -> str:
        """Quote a column name, upper-cased like the rest of this connector."""
        return self._quote_identifier(column.upper())

    def _column_lookup(self, table: str, column: str) -> tuple[str, str, str, str]:
        """The columns view of the table's own database, with every name upper-cased."""
        database, schema, name = self._table_name_parts(table)
        view = f"{self._quote_identifier(database)}{TABLE_NAME_SEPARATOR}{_COLUMNS_VIEW}"
        return view, schema, name, column.upper()

    def _database_metadata(self, view: str) -> str:
        """The metadata ``view`` (`_TABLES_VIEW`, `_COLUMNS_VIEW`) of the connection's database."""
        database = self._quote_identifier(self._database.upper())
        return f"{database}{TABLE_NAME_SEPARATOR}{view}"

    def _quote_listed_table(self, table: str) -> str:
        """A listed table, in the connection's schema."""
        return self._quote_schema_table(table)

    def _quote_schema_table(self, table: str) -> str:
        """``table``, one name as `list_tables` returns it, in the connection's schema.

        The database, schema and table are upper-cased like `_table_name_parts`,
        since quoted Snowflake identifiers are case-sensitive.
        """
        return self._quote_name_parts(
            part.upper() for part in (self._database, self._schema, table)
        )

    def _fetch_one(
        self, sql: str, parameters: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Run ``sql`` and return its single row keyed by lower-case column alias."""
        if parameters is None:
            return self._query(sql)[0]
        return self._query(sql, parameters)[0]

    def namespace(self) -> RelationNamespace:
        """The database and schema of the connection string."""
        return RelationNamespace(database=self._database, schema=self._schema)

    def list_tables(self) -> list[str]:
        """List all tables and views in the schema."""
        sql = (
            f"SELECT table_name FROM {self._database_metadata(_TABLES_VIEW)} "
            f"WHERE table_schema = %s "
            f"AND table_type IN ('BASE TABLE', 'VIEW') "
            f"ORDER BY table_name"
        )
        rows = self._query(sql, (self._schema.upper(),))
        return [r["table_name"].lower() for r in rows]

    def get_row_count(self, table: str) -> int:
        """Return row count for a table."""
        fqn = self._quote_schema_table(table)
        rows = self._query(f"SELECT COUNT(*) AS cnt FROM {fqn}")
        return int(rows[0]["cnt"]) if rows else 0

    def get_columns(self, table: str) -> list[dict]:
        """Return column metadata from INFORMATION_SCHEMA."""
        sql = (
            f"SELECT column_name, data_type, is_nullable, datetime_precision "
            f"FROM {self._database_metadata(_COLUMNS_VIEW)} "
            f"WHERE table_schema = %s "
            f"AND table_name = %s "
            f"ORDER BY ordinal_position"
        )
        rows = self._query(sql, (self._schema.upper(), table.upper()))
        return [
            {
                "name": r["column_name"].lower(),
                "type": r["data_type"],
                "nullable": r["is_nullable"] == "YES",
                **(
                    {DATETIME_PRECISION: int(r[DATETIME_PRECISION])}
                    if r.get(DATETIME_PRECISION) is not None
                    and str(r["data_type"]).upper().startswith("TIMESTAMP")
                    else {}
                ),
            }
            for r in rows
        ]

    def _latest_watermark_value(self, quoted_column: str, data_type: object) -> str:
        if not _has_submicrosecond_precision(data_type):
            return super()._latest_watermark_value(quoted_column, data_type)
        format_model = "YYYY-MM-DD HH24:MI:SS.FF9"
        if _has_time_zone(str(data_type or "")):
            format_model += "TZH:TZM"
        return f"TO_VARCHAR(MAX({quoted_column}), '{format_model}')"

    def get_column_stats(self, table: str, column: str) -> dict:
        """Calculate statistics for a column."""
        fqn = self._quote_schema_table(table)
        col = self._quote_column(column)
        stats: dict[str, Any] = {}

        # Null and distinct counts
        sql = (
            f"SELECT "
            f"  COUNT_IF({col} IS NULL) AS null_count, "
            f"  COUNT(DISTINCT {col}) AS distinct_count "
            f"FROM {fqn}"
        )
        rows = self._query(sql)
        if rows:
            stats["null_count"] = int(rows[0]["null_count"])
            stats["distinct_count"] = int(rows[0]["distinct_count"])
        else:
            stats["null_count"] = 0
            stats["distinct_count"] = 0

        # Numeric stats
        try:
            sql = (
                f"SELECT "
                f"  AVG(TRY_CAST({col} AS FLOAT)) AS mean, "
                f"  STDDEV(TRY_CAST({col} AS FLOAT)) AS stddev "
                f"FROM {fqn}"
            )
            rows = self._query(sql)
            if rows:
                stats["mean"] = rows[0]["mean"]
                stats["stddev"] = rows[0]["stddev"]
            else:
                stats["mean"] = stats["stddev"] = None
        except Exception:
            stats["mean"] = stats["stddev"] = None

        return stats

    def get_last_modified(self, table: str) -> datetime | None:
        """Return last modification time from INFORMATION_SCHEMA.TABLES."""
        sql = (
            f"SELECT last_altered "
            f"FROM {self._database_metadata(_TABLES_VIEW)} "
            f"WHERE table_schema = %s "
            f"AND table_name = %s"
        )
        try:
            rows = self._query(sql, (self._schema.upper(), table.upper()))
            if rows and rows[0]["last_altered"]:
                ts = rows[0]["last_altered"]
                if isinstance(ts, datetime):
                    return ts
                return datetime.fromisoformat(str(ts))
        except Exception:
            pass
        return None
