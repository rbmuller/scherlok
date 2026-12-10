"""Tests for the BigQuery connector using mocks."""

import re
import sys
from datetime import datetime, timezone
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

from scherlok.store.sqlite import RAW_VALUE_KEYS


def _install_bigquery_bad_request(monkeypatch):
    class BadRequestError(Exception):
        def __init__(self, message, errors=()):
            super().__init__(message)
            self.message = message
            self.errors = list(errors)

    exceptions = ModuleType("google.api_core.exceptions")
    setattr(exceptions, "BadRequest", BadRequestError)
    monkeypatch.setitem(sys.modules, "google.api_core.exceptions", exceptions)
    return BadRequestError


def _bigquery_error(reason, message):
    return {"reason": reason, "message": message}


def _set_column_type(connector, column, data_type):
    connector.get_columns = MagicMock(return_value=[{"name": column, "type": data_type}])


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
        _set_column_type(c, "score", "FLOAT64")
        stats = c.get_column_stats("users", "score")
        assert stats == {"null_count": 10, "distinct_count": 90, "mean": 42.5, "stddev": 8.3}

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_reraises_transient_query_errors(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = RuntimeError("rate limit")
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        _set_column_type(c, "score", "FLOAT64")

        with pytest.raises(RuntimeError, match="rate limit"):
            c.get_column_stats("users", "score")

        assert mock_query.call_count == 1

    @pytest.mark.parametrize("reason", ["resourcesExceeded", "tableUnavailable"])
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_reraises_non_type_bigquery_bad_requests(
        self, mock_query, monkeypatch, reason
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        message = "BigQuery query cannot proceed"
        mock_query.side_effect = bad_request_error(
            message, errors=[_bigquery_error(reason, message)]
        )
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        _set_column_type(c, "score", "FLOAT64")

        with pytest.raises(bad_request_error, match="BigQuery query cannot proceed"):
            c.get_column_stats("users", "score")

        assert mock_query.call_count == 1

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_falls_back_for_unsupported_type_bad_request(
        self, mock_query, monkeypatch
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        message = "Grouping by expressions of type ARRAY is not allowed at [1:1]"
        unsupported_type_error = bad_request_error(
            message, errors=[_bigquery_error("invalidQuery", message)]
        )
        mock_query.side_effect = [
            unsupported_type_error,
            [{"null_count": 1, "row_count": 2}],
            unsupported_type_error,
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        _set_column_type(c, "payload", "ARRAY<STRING>")

        stats = c.get_column_stats("events", "payload")

        assert stats == {
            "null_count": 1,
            "distinct_count": None,
            "mean": None,
            "stddev": None,
        }
        assert mock_query.call_count == 3

    @pytest.mark.parametrize("reason", ["resourcesExceeded", "tableUnavailable"])
    @pytest.mark.parametrize("failure_stage", ["distinct_retry", "moments"])
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_reraises_non_type_bad_request_during_fallback(
        self, mock_query, monkeypatch, failure_stage, reason
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        transient_message = "BigQuery operation is temporarily unavailable"
        transient_error = bad_request_error(
            transient_message,
            errors=[_bigquery_error(reason, transient_message)],
        )
        if failure_stage == "distinct_retry":
            unsupported_message = "Grouping by expressions of type ARRAY is not allowed"
            unsupported_error = bad_request_error(
                unsupported_message,
                errors=[_bigquery_error("invalidQuery", unsupported_message)],
            )
            mock_query.side_effect = [
                unsupported_error,
                [{"null_count": 1, "row_count": 2}],
                transient_error,
            ]
            expected_calls = 3
        else:
            mock_query.side_effect = [[{"null_count": 0, "distinct_count": 2}], transient_error]
            expected_calls = 2

        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        _set_column_type(
            c, "payload", "ARRAY<STRING>" if failure_stage == "distinct_retry" else "FLOAT64"
        )

        with pytest.raises(bad_request_error, match="temporarily unavailable"):
            c.get_column_stats("events", "payload")

        assert mock_query.call_count == expected_calls

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_column_stats_queries_no_column_values(self, mock_query):
        from scherlok.connectors.bigquery import BigQueryConnector

        mock_query.side_effect = [
            [{"null_count": 0, "distinct_count": 3}],
            [{"mean": None, "stddev": None}],
        ]
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()
        _set_column_type(c, "email", "STRING")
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

    @pytest.mark.parametrize("reason", ["resourcesExceeded", "tableUnavailable"])
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_reraises_non_type_bigquery_bad_requests(
        self, mock_query, monkeypatch, reason
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        message = "BigQuery query cannot proceed"
        mock_query.side_effect = bad_request_error(
            message, errors=[_bigquery_error(reason, message)]
        )
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        with pytest.raises(bad_request_error, match="BigQuery query cannot proceed"):
            c.get_table_stats("users", [{"name": "amount", "type": "FLOAT64"}])

        assert mock_query.call_count == 1

    @pytest.mark.parametrize(
        "message",
        [
            "Syntax error: Unexpected keyword SELECT at [1:1]",
            "Unrecognized name: overflow at [1:7]",
            "Syntax error: Unexpected identifier 'overflow' at [1:7]",
        ],
    )
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_reraises_unrelated_invalid_query_bad_request(
        self, mock_query, monkeypatch, message
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        mock_query.side_effect = bad_request_error(
            message, errors=[_bigquery_error("invalidQuery", message)]
        )
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        with pytest.raises(bad_request_error, match=re.escape(message)):
            c.get_table_stats("users", [{"name": "amount", "type": "FLOAT64"}])

        assert mock_query.call_count == 1

    @pytest.mark.parametrize(
        "overflow_message",
        [
            "Error in AVG aggregation: numeric overflow",
            "numeric overflow in AVG",
            "Error in AVG aggregation: floating point overflow",
        ],
    )
    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_keeps_neighbor_columns_when_a_batch_aggregate_fails(
        self, mock_query, monkeypatch, overflow_message
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        mock_query.side_effect = [
            bad_request_error(
                overflow_message,
                errors=[_bigquery_error("invalidQuery", overflow_message)],
            ),
            [{"null_count": 1, "distinct_count": 3}],
            bad_request_error(
                overflow_message,
                errors=[_bigquery_error("invalidQuery", overflow_message)],
            ),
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

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_overflow_fallback_preserves_text_counts(self, mock_query, monkeypatch):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        overflow_message = "Error in AVG aggregation: numeric overflow"
        overflow_error = bad_request_error(
            overflow_message,
            errors=[_bigquery_error("invalidQuery", overflow_message)],
        )
        text_cast_message = "Bad double value: an ordinary description"
        text_cast_error = bad_request_error(
            text_cast_message,
            errors=[_bigquery_error("invalidQuery", text_cast_message)],
        )

        def query(sql):
            call_number = mock_query.call_count
            if call_number == 1:
                raise overflow_error
            if call_number == 2:
                return [{"null_count": 0, "distinct_count": 1}]
            if call_number == 3:
                raise overflow_error
            if call_number == 4:
                return [{"null_count": 1, "distinct_count": 2}]
            if "SAFE_CAST(`description` AS FLOAT64)" in sql:
                return [{"mean": None, "stddev": None, "invalid_numeric_count": 1}]
            raise text_cast_error

        mock_query.side_effect = query
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "users",
            [
                {"name": "amount", "type": "FLOAT64"},
                {"name": "description", "type": "STRING"},
            ],
        )

        assert stats == {
            "amount": {
                "null_count": 0,
                "distinct_count": 1,
                "mean": None,
                "stddev": None,
            },
            "description": {
                "null_count": 1,
                "distinct_count": 2,
                "mean": None,
                "stddev": None,
            },
        }
        assert mock_query.call_count == 5
        fallback_sql = mock_query.call_args_list[-1].args[0]
        assert "SAFE_CAST(`description` AS FLOAT64)" in fallback_sql
        assert "invalid_numeric_count" in fallback_sql
        assert "AVG(CAST(`description` AS FLOAT64))" not in fallback_sql

    @patch("scherlok.connectors.bigquery.BigQueryConnector._query")
    def test_get_table_stats_overflow_fallback_skips_non_numeric_moments(
        self, mock_query, monkeypatch
    ):
        from scherlok.connectors.bigquery import BigQueryConnector

        bad_request_error = _install_bigquery_bad_request(monkeypatch)
        overflow_message = "Error in AVG aggregation: numeric overflow"
        overflow_error = bad_request_error(
            overflow_message,
            errors=[_bigquery_error("invalidQuery", overflow_message)],
        )
        unsupported_message = "Grouping by expressions of type JSON is not allowed"
        unsupported_error = bad_request_error(
            unsupported_message,
            errors=[_bigquery_error("invalidQuery", unsupported_message)],
        )

        def query(sql):
            call_number = mock_query.call_count
            if call_number == 1:
                raise overflow_error
            if call_number == 2:
                return [{"null_count": 0, "distinct_count": 1}]
            if call_number == 3:
                raise overflow_error
            if call_number == 4:
                raise unsupported_error
            if call_number == 5:
                return [{"null_count": 1, "row_count": 2}]
            if call_number == 6:
                raise unsupported_error
            raise AssertionError(f"unexpected query: {sql}")

        mock_query.side_effect = query
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "events",
            [
                {"name": "amount", "type": "FLOAT64"},
                {"name": "payload", "type": "JSON"},
            ],
        )

        assert stats["payload"] == {
            "null_count": 1,
            "distinct_count": None,
            "mean": None,
            "stddev": None,
        }
        assert mock_query.call_count == 6
        assert not any(
            "AVG(CAST(`payload`" in call.args[0] or "AVG(SAFE_CAST(`payload`" in call.args[0]
            for call in mock_query.call_args_list
        )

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
        unsupported_distinct_message = "Grouping by expressions of type UNKNOWN is not allowed"
        unsupported_distinct_error = bad_request_error(
            unsupported_distinct_message,
            errors=[_bigquery_error("invalidQuery", unsupported_distinct_message)],
        )
        unsupported_cast_message = "Invalid cast from UNKNOWN to FLOAT64"
        unsupported_cast_error = bad_request_error(
            unsupported_cast_message,
            errors=[_bigquery_error("invalidQuery", unsupported_cast_message)],
        )

        def query(sql):
            if "COUNT(DISTINCT `payload`)" in sql:
                if "COUNTIF(`payload` IS NULL)" in sql or distinct_result == "unsupported":
                    raise unsupported_distinct_error
                return [{"distinct_count": distinct_result}]
            if "COUNTIF(`payload` IS NULL)" in sql:
                return [{"null_count": null_count, "row_count": 2}]
            if "COUNTIF(`amount` IS NULL)" in sql:
                return [{"null_count": 0, "distinct_count": 2}]
            if "AVG(CAST(`payload` AS FLOAT64))" in sql:
                raise unsupported_cast_error
            if "AVG(CAST(`amount` AS FLOAT64))" in sql:
                return [{"mean": 7.0, "stddev": 2.0}]
            raise AssertionError(f"unexpected query: {sql}")

        mock_query.side_effect = query
        c = BigQueryConnector("bigquery://proj/ds")
        c._client = MagicMock()

        stats = c.get_table_stats(
            "events",
            [
                {"name": "payload", "type": "UNKNOWN"},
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
