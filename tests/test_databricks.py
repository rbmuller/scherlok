"""Databricks connector tests without a live workspace."""

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from scherlok.connectors import get_connector
from scherlok.connectors.databricks import DatabricksConnector
from scherlok.dbt.profiles import ProfileResolutionError, _databricks_connection_string
from scherlok.service import connection_scope

URL = "databricks://workspace.example?http_path=%2Fsql%2F1&catalog=Sales&schema=Raw"


@pytest.fixture
def connector():
    return DatabricksConnector(URL)


def test_registration_namespace_and_scope(connector):
    assert isinstance(get_connector(URL), DatabricksConnector)
    assert connector.namespace().database == "Sales"
    assert connector.namespace().schema == "Raw"
    assert connection_scope(URL) == "databricks://workspace.example/Sales/Raw"
    assert connection_scope(URL.replace("schema=Raw", "schema=Other")) != connection_scope(URL)
    assert "sql" not in connection_scope(URL)


def test_rejects_incomplete_url():
    with pytest.raises(ValueError, match="http_path"):
        DatabricksConnector("databricks://workspace?catalog=one")


def test_missing_token_is_actionable(connector, monkeypatch):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    assert not connector.connect()
    assert "DATABRICKS_TOKEN" in connector.last_error


def test_sql_connection_uses_environment_token(connector, monkeypatch):
    import sys
    from types import ModuleType

    sql = MagicMock()
    package = ModuleType("databricks")
    package.sql = sql
    monkeypatch.setitem(sys.modules, "databricks", package)
    monkeypatch.setenv("DATABRICKS_TOKEN", "secret")
    assert connector.connect()
    sql.connect.assert_called_once_with(
        server_hostname="workspace.example",
        http_path="/sql/1",
        access_token="secret",
        catalog="Sales",
        schema="Raw",
    )
    connector.close()
    sql.connect.return_value.close.assert_called_once()


def test_connection_errors_redact_token(connector, monkeypatch):
    import sys
    from types import ModuleType

    sql = MagicMock()
    sql.connect.side_effect = RuntimeError("bad secret")
    package = ModuleType("databricks")
    package.sql = sql
    monkeypatch.setitem(sys.modules, "databricks", package)
    monkeypatch.setenv("DATABRICKS_TOKEN", "secret")
    assert not connector.connect()
    assert "secret" not in connector.last_error


def test_list_and_columns_are_scoped_and_bound(connector, monkeypatch):
    query = MagicMock(
        side_effect=[
            [{"table_name": "orders"}],
            [{"column_name": "id", "data_type": "BIGINT", "is_nullable": "NO"}],
        ]
    )
    monkeypatch.setattr(connector, "_query", query)
    assert connector.list_tables() == ["orders"]
    assert connector.get_columns("orders") == [{"name": "id", "type": "BIGINT", "nullable": False}]
    assert query.call_args_list[0].args[1] == ("sales", "raw")
    assert query.call_args_list[1].args[1] == ("sales", "raw", "orders")
    assert "`Sales`.information_schema.columns" in query.call_args_list[1].args[0]


def test_counts_quote_identifiers(connector, monkeypatch):
    query = MagicMock(
        side_effect=[{"null_count": 1, "distinct_count": 2}, {"mean": 2, "stddev": 1}]
    )
    monkeypatch.setattr(connector, "_fetch_one", query)
    assert connector.get_column_stats("order`s", "amount")["mean"] == 2.0
    assert "`Sales`.`Raw`.`order``s`" in query.call_args_list[0].args[0]


def test_delta_history_precedes_metadata(connector, monkeypatch):
    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    query = MagicMock(return_value=[{"timestamp": stamp}])
    monkeypatch.setattr(connector, "_query", query)
    assert connector.get_last_modified("orders") == stamp
    assert "DESCRIBE HISTORY" in query.call_args.args[0]
    assert query.call_count == 1


def test_history_failure_falls_back_to_catalog(connector, monkeypatch):
    query = MagicMock(
        side_effect=[RuntimeError("not Delta"), [{"last_altered": "2026-01-01T00:00:00"}]]
    )
    monkeypatch.setattr(connector, "_query", query)
    assert connector.get_last_modified("orders") == datetime(2026, 1, 1)
    assert query.call_args.args[1] == ("sales", "raw", "orders")


def test_dbt_profile_never_embeds_token():
    url = _databricks_connection_string(
        {
            "host": "workspace.example",
            "http_path": "/sql/1",
            "catalog": "Sales",
            "schema": "Raw",
            "token": "secret",
        }
    )
    assert "secret" not in url
    assert DatabricksConnector(url).namespace().schema == "Raw"
    with pytest.raises(ProfileResolutionError):
        _databricks_connection_string({"host": "workspace.example"})
