"""Tests for the Snowflake connector using mocks."""

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from scherlok.store.sqlite import RAW_VALUE_KEYS


class TestSnowflakeConnector:
    def test_parse_valid_connection_string(self):
        from scherlok.connectors.snowflake import SnowflakeConnector

        c = SnowflakeConnector("snowflake://myaccount/mydb/myschema")
        assert c._account == "myaccount"
        assert c._database == "mydb"
        assert c._schema == "myschema"

    def test_parse_invalid_connection_string(self):
        from scherlok.connectors.snowflake import SnowflakeConnector

        with pytest.raises(ValueError, match="snowflake://account/database/schema"):
            SnowflakeConnector("snowflake://only-account/database")

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_row_count(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.return_value = [{"cnt": 5000}]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        assert c.get_row_count("users") == 5000

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_list_tables(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.return_value = [
            {"table_name": "USERS"},
            {"table_name": "ORDERS"},
        ]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        tables = c.list_tables()
        # Result is lowercased
        assert tables == ["users", "orders"]
        # Regression for #7: query must include both BASE TABLE and VIEW
        sql = mock_query.call_args.args[0]
        assert "'BASE TABLE'" in sql and "'VIEW'" in sql

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_list_tables_includes_views(self, mock_query):
        """Issue #7: views (e.g. dbt staging models) must be discoverable."""
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.return_value = [
            {"table_name": "FCT_ORDERS"},  # table
            {"table_name": "STG_USERS"},  # view
        ]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        tables = c.list_tables()
        assert "stg_users" in tables
        assert "fct_orders" in tables

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_columns(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.return_value = [
            {"column_name": "ID", "data_type": "NUMBER", "is_nullable": "NO"},
            {"column_name": "NAME", "data_type": "VARCHAR", "is_nullable": "YES"},
        ]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        cols = c.get_columns("users")
        assert len(cols) == 2
        assert cols[0]["name"] == "id"
        assert cols[0]["type"] == "NUMBER"
        assert cols[0]["nullable"] is False
        assert cols[1]["nullable"] is True

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_columns_preserves_timestamp_precision(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.return_value = [
            {
                "column_name": "LOADED_AT",
                "data_type": "TIMESTAMP_NTZ",
                "is_nullable": "NO",
                "datetime_precision": 9,
            }
        ]
        connector = SnowflakeConnector("snowflake://acc/db/schema")
        connector._conn = MagicMock()

        columns = connector.get_columns("events")

        assert columns[0]["type"] == "TIMESTAMP_NTZ"
        assert columns[0]["datetime_precision"] == 9

        from scherlok.profiler.schema import profile_schema

        assert profile_schema(connector, "events") == {
            "columns": [{"name": "loaded_at", "type": "TIMESTAMP_NTZ", "nullable": False}]
        }

    @pytest.mark.parametrize(
        ("data_type", "format_model"),
        [
            ("TIMESTAMP_NTZ(9)", "YYYY-MM-DD HH24:MI:SS.FF9"),
            ("TIMESTAMP_TZ(9)", "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"),
            ("TIMESTAMP_LTZ(9)", "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"),
        ],
    )
    def test_get_latest_timestamp_uses_explicit_nanosecond_format(self, data_type, format_model):
        from scherlok.connectors.snowflake import SnowflakeConnector

        connector = SnowflakeConnector("snowflake://acc/db/schema")
        captured = {}
        connector._fetch_one = lambda sql, parameters=None: captured.update(
            sql=sql, parameters=parameters
        ) or {"latest": "2026-12-10 12:00:00.123456789"}

        connector.get_latest_timestamp("events", "loaded_at", data_type)

        assert f"TO_VARCHAR(MAX(\"LOADED_AT\"), '{format_model}')" in captured["sql"]

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_column_stats(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.side_effect = [
            [{"null_count": 10, "distinct_count": 90}],
            [{"mean": 42.5, "stddev": 8.3}],
        ]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        stats = c.get_column_stats("users", "score")
        assert stats == {"null_count": 10, "distinct_count": 90, "mean": 42.5, "stddev": 8.3}

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_column_stats_queries_no_column_values(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.side_effect = [
            [{"null_count": 0, "distinct_count": 3}],
            [{"mean": None, "stddev": None}],
        ]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        stats = c.get_column_stats("users", "email")
        assert stats.keys().isdisjoint(RAW_VALUE_KEYS)
        assert mock_query.call_count == 2
        for (sql,), _ in mock_query.call_args_list:
            assert "MIN(" not in sql
            assert "MAX(" not in sql
            assert "GROUP BY" not in sql

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_last_modified(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        ts = datetime(2026, 4, 20, 12, 0, 0)
        mock_query.return_value = [{"last_altered": ts}]
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        result = c.get_last_modified("users")
        assert result == ts

    @patch("scherlok.connectors.snowflake.SnowflakeConnector._query")
    def test_get_last_modified_none(self, mock_query):
        from scherlok.connectors.snowflake import SnowflakeConnector

        mock_query.side_effect = Exception("not found")
        c = SnowflakeConnector("snowflake://acc/db/schema")
        c._conn = MagicMock()
        assert c.get_last_modified("users") is None
