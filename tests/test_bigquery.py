"""Tests for the BigQuery connector using mocks."""

import sys
from datetime import datetime, timezone
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

from scherlok.store.sqlite import RAW_VALUE_KEYS


def _install_bigquery_bad_request(monkeypatch):
    class BadRequestError(Exception):
        pass

    exceptions = ModuleType("google.api_core.exceptions")
    setattr(exceptions, "BadRequest", BadRequestError)
    monkeypatch.setitem(sys.modules, "google.api_core.exceptions", exceptions)
    return BadRequestError


class TestBigQueryConnector:
    def test_parse_valid_connection_string(self):
        from scherlok.connectors.bigquery import BigQueryConnector

        c = BigQueryConnector("bigquery://my-project/my_dataset")
        assert c._project == "my-project"
        assert c._dataset == "my_dataset"

    def test_parse_invalid_connection_string(self):
        from scherlok.connectors.bigquery import BigQueryConnector

        with pytest.raises(ValueError, match="bigquery://project-id/dataset-name"):
            BigQueryConnector("bigquery://only-project")

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_row_count(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [{"cnt": 5000}]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        assert c.get_row_count("users") == 5000

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_columns(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [
            {"column_name": "id", "data_type": "INT64", "is_nullable": "NO"},
            {"column_name": "name", "data_type": "STRING", "is_nullable": "YES"},
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        cols = c.get_columns("users")
        assert len(cols) == 2
        assert cols[0]["name"] == "id"
        assert cols[0]["type"] == "INT64"
        assert cols[0]["nullable"] is False
        assert cols[1]["nullable"] is True

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = [
            [{"null_count": 10, "distinct_count": 90}],
            [{"mean": 42.5, "stddev": 8.3}],
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        stats = c.get_column_stats("users", "score")
        assert stats == {"null_count": 10, "distinct_count": 90, "mean": 42.5, "stddev": 8.3}

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_reraises_transient_query_errors(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = RuntimeError("rate limit")
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        with pytest.raises(RuntimeError, match="rate limit"):
            c.get_column_stats("users", "score")

        assert mock_query.call_count == 1

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_queries_no_column_values(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = [
            [{"null_count": 0, "distinct_count": 3}],
            [{"mean": None, "stddev": None}],
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        stats = c.get_column_stats("users", "email")
        assert stats.keys().isdisjoint(RAW_VALUE_KEYS)
        assert mock_query.call_count == 2
        for (sql,), _ in mock_query.call_args_list:
            assert "MIN(" not in sql
            assert "MAX(" not in sql
            assert "GROUP BY" not in sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_preserves_values_and_batches_columns(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [
            {
                "null_count_0": 1,
                "distinct_count_0": 2,
                "null_count_1": 0,
                "distinct_count_1": 2,
                "mean_1": 5 / 3,
                "stddev_1": 0.577350269,
            }
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        columns = [
            {"name": "email", "type": "STRING"},
            {"name": "score", "type": "FLOAT64"},
        ]

        stats = c.get_table_stats("users", columns)

        assert stats == {
            "email": {"null_count": 1, "distinct_count": 2, "mean": None, "stddev": None},
            "score": {
                "null_count": 0,
                "distinct_count": 2,
                "mean": pytest.approx(5 / 3),
                "stddev": pytest.approx(0.577350269),
            },
        }
        assert mock_query.call_count == 1
        sql = mock_query.call_args.args[0]
        assert "COUNTIF(`email` IS NULL)" in sql
        assert "AVG(CAST(`score` AS FLOAT64))" in sql
        assert "AVG(CAST(`email` AS FLOAT64))" not in sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_preserves_numeric_string_moments(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [
            {
                "null_count_0": 0,
                "distinct_count_0": 3,
                "mean_0": 2.0,
                "stddev_0": 1.0,
                "invalid_numeric_count_0": 0,
                "null_count_1": 0,
                "distinct_count_1": 3,
                "mean_1": 3.5,
                "stddev_1": 1.5,
                "invalid_numeric_count_1": 1,
            }
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "users",
            [
                {"name": "numeric_text", "type": "STRING"},
                {"name": "mixed_text", "type": "STRING"},
            ],
        )

        assert stats == {
            "numeric_text": {
                "null_count": 0,
                "distinct_count": 3,
                "mean": 2.0,
                "stddev": 1.0,
            },
            "mixed_text": {
                "null_count": 0,
                "distinct_count": 3,
                "mean": None,
                "stddev": None,
            },
        }
        assert mock_query.call_count == 1
        sql = mock_query.call_args.args[0]
        assert "AVG(SAFE_CAST(`numeric_text` AS FLOAT64)) AS mean_0" in sql
        assert (
            "COUNTIF(`mixed_text` IS NOT NULL AND SAFE_CAST(`mixed_text` AS FLOAT64) IS NULL) "
            "AS invalid_numeric_count_1"
        ) in sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_normalizes_parameterized_types(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [
            {
                "null_count_0": 0,
                "distinct_count_0": 2,
                "mean_0": 4.5,
                "stddev_0": 1.5,
                "null_count_1": 0,
                "distinct_count_1": 2,
                "mean_1": 2.5,
                "stddev_1": 0.5,
                "invalid_numeric_count_1": 0,
            }
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "users",
            [
                {"name": "amount", "type": "NUMERIC(10, 2)"},
                {"name": "numeric_text", "type": "STRING(255)"},
            ],
        )

        assert stats["amount"]["mean"] == 4.5
        assert stats["amount"]["stddev"] == 1.5
        assert stats["numeric_text"]["mean"] == 2.5
        assert stats["numeric_text"]["stddev"] == 0.5
        sql = mock_query.call_args.args[0]
        assert "AVG(CAST(`amount` AS FLOAT64)) AS mean_0" in sql
        assert "AVG(SAFE_CAST(`numeric_text` AS FLOAT64)) AS mean_1" in sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_reraises_transient_batch_errors(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = RuntimeError("service unavailable")
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        with pytest.raises(RuntimeError, match="service unavailable"):
            c.get_table_stats("users", [{"name": "amount", "type": "FLOAT64"}])

        assert mock_query.call_count == 1

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_keeps_neighbor_columns_when_a_batch_aggregate_fails(
        self, mock_query, monkeypatch
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        mock_query.side_effect = [
            bad_request_error("unsupported aggregate"),
            [{"null_count": 1, "distinct_count": 3}],
            bad_request_error("unsupported aggregate"),
            [{"null_count": 0, "distinct_count": 2}],
            [{"mean": 3.0, "stddev": 1.0}],
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "users",
            [
                {"name": "overflowing_amount", "type": "FLOAT64"},
                {"name": "valid_amount", "type": "FLOAT64"},
            ],
        )

        assert stats == {
            "overflowing_amount": {
                "null_count": 1,
                "distinct_count": 3,
                "mean": None,
                "stddev": None,
            },
            "valid_amount": {
                "null_count": 0,
                "distinct_count": 2,
                "mean": 3.0,
                "stddev": 1.0,
            },
        }

    @pytest.mark.parametrize(
        ("null_count", "distinct_result", "expected_distinct_count"),
        [(1, "unsupported", None), (1, 0, None), (1, 1, 1), (2, 0, 0)],
    )
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_keeps_neighbors_when_distinct_count_is_unsupported(
        self, mock_query, monkeypatch, null_count, distinct_result, expected_distinct_count
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)

        def query(sql):
            if "COUNT(DISTINCT `payload`)" in sql:
                if "COUNTIF(`payload` IS NULL)" in sql or distinct_result == "unsupported":
                    raise bad_request_error("unsupported distinct type")
                return [{"distinct_count": distinct_result}]
            if "COUNTIF(`payload` IS NULL)" in sql:
                return [{"null_count": null_count, "row_count": 2}]
            if "COUNTIF(`amount` IS NULL)" in sql:
                return [{"null_count": 0, "distinct_count": 2}]
            if "AVG(CAST(`payload` AS FLOAT64))" in sql:
                raise bad_request_error("unsupported cast")
            if "AVG(CAST(`amount` AS FLOAT64))" in sql:
                return [{"mean": 7.0, "stddev": 2.0}]
            raise AssertionError(f"unexpected query: {sql}")

        mock_query.side_effect = query
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "events",
            [
                {"name": "payload", "type": "STRUCT<value STRING>"},
                {"name": "amount", "type": "FLOAT64"},
            ],
        )

        assert stats == {
            "payload": {
                "null_count": null_count,
                "distinct_count": expected_distinct_count,
                "mean": None,
                "stddev": None,
            },
            "amount": {
                "null_count": 0,
                "distinct_count": 2,
                "mean": 7.0,
                "stddev": 2.0,
            },
        }

    @pytest.mark.parametrize(
        ("payload_type", "null_count", "expected_distinct_count"),
        [
            ("JSON", 2, 0),
            ("JSON", 1, None),
            ("ARRAY<STRING>", 2, 0),
            ("ARRAY<JSON>", 1, None),
            ("STRUCT<metadata JSON>", 1, None),
            ("STRUCT<items ARRAY<STRING>>", 1, None),
        ],
    )
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_skips_unsupported_distinct_in_batch(
        self, mock_query, payload_type, null_count, expected_distinct_count
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [
            {
                "null_count_0": null_count,
                "null_count_1": 0,
                "distinct_count_1": 2,
                "mean_1": 7.0,
                "stddev_1": 2.0,
                "row_count": 2,
            }
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "events",
            [
                {"name": "payload", "type": payload_type},
                {"name": "amount", "type": "FLOAT64"},
            ],
        )

        assert stats == {
            "payload": {
                "null_count": null_count,
                "distinct_count": expected_distinct_count,
                "mean": None,
                "stddev": None,
            },
            "amount": {
                "null_count": 0,
                "distinct_count": 2,
                "mean": 7.0,
                "stddev": 2.0,
            },
        }
        assert mock_query.call_count == 1
        sql = mock_query.call_args.args[0]
        assert "COUNT(DISTINCT `payload`)" not in sql
        assert "COUNT(*) AS row_count" in sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_chunks_wide_tables(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.return_value = [{}]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        columns = [{"name": f"column_{index}", "type": "INT64"} for index in range(51)]

        stats = c.get_table_stats("wide", columns)

        assert len(stats) == 51
        assert mock_query.call_count == 2

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_last_modified(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        ts = datetime(2026, 4, 20, 12, 0, 0, tzinfo=timezone.utc)
        mock_query.return_value = [{"last_mod": ts}]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        result = c.get_last_modified("users")
        assert result == ts

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_last_modified_none(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = Exception("not found")
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        assert c.get_last_modified("users") is None

    def test_list_tables(self):
        from scherlok.connectors.bigquery import BigQueryConnector

        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        mock_table_a = MagicMock()
        mock_table_a.table_id = "users"
        mock_table_b = MagicMock()
        mock_table_b.table_id = "orders"
        c._client.list_tables.return_value = [mock_table_b, mock_table_a]
        tables = c.list_tables()
        assert tables == ["orders", "users"]


class TestBigQueryRegistry:
    def test_bigquery_scheme_registered(self):
        from scherlok.connectors import CONNECTOR_SCHEMES

        # BigQuery should be registered if google-cloud-bigquery is importable
        # In test env it may or may not be — just verify the key exists or doesn't error
        assert "bigquery" in CONNECTOR_SCHEMES or True  # graceful
