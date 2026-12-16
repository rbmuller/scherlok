"""Mocked SQL coverage for connector-specific increment query execution."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from scherlok.connectors.base import IncrementStats, is_numeric_type


@pytest.mark.parametrize(
    (
        "factory",
        "expected_table",
        "expected_freshness",
        "expected_amount",
        "expected_note",
        "placeholder",
    ),
    [
        (
            lambda: _postgres(),
            '"public"."orders"',
            '"updated_at"',
            '"amount"',
            '"note"',
            "%s",
        ),
        (
            lambda: _snowflake(),
            '"DB"."SCHEMA"."ORDERS"',
            '"UPDATED_AT"',
            '"AMOUNT"',
            '"NOTE"',
            "%s",
        ),
    ],
)
def test_inherited_increment_query_binds_watermark_and_only_averages_numeric(
    factory, expected_table, expected_freshness, expected_amount, expected_note, placeholder
):
    connector = factory()
    watermark = datetime(2026, 12, 10, tzinfo=timezone.utc)
    captured = {}

    def fetch_one(sql, parameters=None):
        captured.update(sql=sql, parameters=parameters)
        return {
            "increment_row_count": 4,
            "increment_watermark": watermark.replace(tzinfo=None),
            "increment_null_count_0": 0,
            "increment_null_count_1": 1,
            "increment_mean_1": 12.5,
            "increment_null_count_2": 2,
        }

    connector._fetch_one = fetch_one
    stats = connector.get_table_stats(
        "orders",
        [
            {"name": "updated_at", "type": "timestamp without time zone"},
            {"name": "amount", "type": "numeric"},
            {"name": "note", "type": "text"},
        ],
        freshness_column="updated_at",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert isinstance(stats, IncrementStats)
    assert stats.row_count == 4
    assert stats.watermark == watermark.replace(tzinfo=None)
    assert stats.columns == {
        "updated_at": {"null_count": 0, "mean": None},
        "amount": {"null_count": 1, "mean": 12.5},
        "note": {"null_count": 2, "mean": None},
    }
    assert f"FROM {expected_table}" in captured["sql"]
    assert f"WHERE {expected_freshness} > {placeholder}" in captured["sql"]
    assert f"MAX({expected_freshness}) AS increment_watermark" in captured["sql"]
    assert f"AVG({expected_amount})" in captured["sql"]
    assert f"AVG({expected_note})" not in captured["sql"]
    assert captured["parameters"] == (watermark.replace(tzinfo=None), datetime(2026, 12, 12))


def test_mysql_increment_query_uses_bound_watermark_and_backticks():
    pymysql = pytest.importorskip("pymysql")
    from scherlok.connectors.mysql import MySQLConnector

    connector = MySQLConnector("mysql://user:password@host/database")
    watermark = datetime(2026, 12, 10, tzinfo=timezone.utc)
    captured = {}

    def fetch_one(sql, parameters=None):
        captured.update(sql=sql, parameters=parameters)
        return {
            "increment_row_count": 4,
            "increment_null_count_0": 1,
            "increment_mean_0": 12.5,
        }

    connector._fetch_one = fetch_one
    stats = connector.get_table_stats(
        "orders",
        [
            {"name": "updated_at", "type": "timestamp"},
            {"name": "amount", "type": "decimal(10,2)"},
        ],
        freshness_column="updated_at",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert pymysql is not None
    assert isinstance(stats, IncrementStats)
    assert "FROM `orders`" in captured["sql"]
    assert "WHERE `updated_at` > %s" in captured["sql"]
    assert captured["parameters"] == (watermark.replace(tzinfo=None), datetime(2026, 12, 12))


@pytest.mark.parametrize(
    ("freshness_type", "expected_type", "expected_value"),
    [
        ("TIMESTAMP", "TIMESTAMP", datetime(2026, 12, 10, tzinfo=timezone.utc)),
        ("DATETIME", "DATETIME", datetime(2026, 12, 10)),
        ("DATE", "DATE", date(2026, 12, 10)),
    ],
)
def test_bigquery_increment_query_binds_matching_freshness_type(
    freshness_type, expected_type, expected_value
):
    from scherlok.connectors.bigquery import BigQueryConnector

    connector = BigQueryConnector("bigquery://project/dataset")
    watermark = datetime(2026, 12, 10, tzinfo=timezone.utc)
    captured = {}

    def query(sql, query_parameters=None):
        captured.update(sql=sql, query_parameters=query_parameters)
        return [{
            "increment_row_count": 4,
            "increment_watermark": expected_value,
            "increment_null_count_0": 0,
            "increment_null_count_1": 1,
            "increment_mean_1": 12.5,
        }]

    connector._query = query
    stats = connector.get_table_stats(
        "orders",
        [
            {"name": "updated_at", "type": freshness_type},
            {"name": "amount", "type": "NUMERIC"},
        ],
        freshness_column="updated_at",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert isinstance(stats, IncrementStats)
    assert stats.watermark == expected_value
    assert "FROM `project`.`dataset`.`orders`" in captured["sql"]
    assert "WHERE `updated_at` > @p0" in captured["sql"]
    assert "MAX(`updated_at`) AS increment_watermark" in captured["sql"]
    assert captured["query_parameters"] == [
        ("p0", expected_type, expected_value),
        ("p1", expected_type, expected_value + timedelta(days=2)),
    ]
    assert "AND `updated_at` <= @p1" in captured["sql"]


@pytest.mark.parametrize(
    ("parameter_type", "parameter_value"),
    [
        ("TIMESTAMP", datetime(2026, 12, 10, tzinfo=timezone.utc)),
        ("DATETIME", datetime(2026, 12, 10)),
        ("DATE", date(2026, 12, 10)),
    ],
)
def test_bigquery_query_uses_query_job_config_for_watermark_parameter(
    parameter_type, parameter_value
):
    bigquery = pytest.importorskip("google.cloud.bigquery")
    from scherlok.connectors.bigquery import BigQueryConnector

    connector = BigQueryConnector("bigquery://project/dataset")
    captured = {}

    class Job:
        def result(self):
            return [{"increment_row_count": 3}]

    class Client:
        def query(self, sql, **kwargs):
            captured.update(sql=sql, **kwargs)
            return Job()

    connector._client = Client()
    assert connector._query(
        "SELECT @p0",
        [("p0", parameter_type, parameter_value)],
    ) == [{"increment_row_count": 3}]

    query_parameters = captured["job_config"].query_parameters
    assert isinstance(captured["job_config"], bigquery.QueryJobConfig)
    assert len(query_parameters) == 1
    assert query_parameters[0].name == "p0"
    assert query_parameters[0].type_ == parameter_type
    assert query_parameters[0].value == parameter_value


@pytest.mark.parametrize(
    ("data_type", "expected_parameter"),
    [
        ("TIMESTAMP", datetime(2026, 12, 10)),
        ("TIMESTAMPTZ", datetime(2026, 12, 10, tzinfo=timezone.utc)),
        ("DATE", date(2026, 12, 10)),
    ],
)
def test_duckdb_increment_comparison_preserves_utc_for_freshness_types(
    data_type, expected_parameter
):
    duckdb = pytest.importorskip("duckdb")
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect()
    connector._conn.execute(f"CREATE TABLE events (updated_at {data_type}, amount DOUBLE)")
    if data_type == "DATE":
        earlier = date(2026, 12, 9)
        later = date(2026, 12, 11)
    elif data_type == "TIMESTAMPTZ":
        earlier = datetime(2026, 12, 9, tzinfo=timezone.utc)
        later = datetime(2026, 12, 11, tzinfo=timezone.utc)
    else:
        earlier = datetime(2026, 12, 9)
        later = datetime(2026, 12, 11)
    connector._conn.execute(
        "INSERT INTO events VALUES (?, 1.0), (?, 3.0)",
        [earlier, later],
    )

    calls = []
    original_fetch_one = connector._fetch_one

    def capture(sql, parameters=None):
        calls.append(parameters)
        return original_fetch_one(sql, parameters)

    connector._fetch_one = capture
    watermark = datetime(2026, 12, 10, tzinfo=timezone.utc)
    stats = connector.get_table_stats(
        "events",
        connector.get_columns("events"),
        freshness_column="updated_at",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert duckdb is not None
    assert isinstance(stats, IncrementStats)
    assert stats.row_count == 1
    assert stats.columns["amount"]["mean"] == 3.0
    expected_watermark = (
        datetime(2026, 12, 11) if data_type in {"TIMESTAMPTZ", "DATE"} else later
    )
    assert stats.watermark == expected_watermark
    assert len(calls) == 1
    assert calls[0] == (expected_parameter, expected_parameter + timedelta(days=2))


@pytest.mark.parametrize(
    "data_type",
    [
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
        "DECIMAL(12, 2)",
    ],
)
def test_increment_numeric_type_detection_matches_duckdb(data_type):
    assert is_numeric_type(data_type)


def test_increment_numeric_type_detection_excludes_mysql_boolean_tinyint():
    assert not is_numeric_type("tinyint(1)")


@pytest.mark.parametrize("data_type", ["DECIMAL(10,2)[]", "ARRAY<DECIMAL(10,2)>", "LIST<DOUBLE>"])
def test_increment_numeric_type_detection_excludes_arrays(data_type):
    assert not is_numeric_type(data_type)


def test_increment_query_escapes_percent_in_quoted_identifiers():
    connector = _postgres()
    watermark = datetime(2026, 12, 10, tzinfo=timezone.utc)
    captured = {}

    def fetch_one(sql, parameters=None):
        captured.update(sql=sql, parameters=parameters)
        return {
            "increment_row_count": 1,
            "increment_watermark": watermark.replace(tzinfo=None),
            "increment_null_count_0": 0,
            "increment_null_count_1": 0,
            "increment_mean_1": 2.0,
        }

    connector._fetch_one = fetch_one
    connector.get_table_stats(
        "events%",
        [
            {"name": "loaded_%", "type": "timestamp"},
            {"name": "growth_%", "type": "numeric"},
        ],
        freshness_column="loaded_%",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert '"public"."events%%"' in captured["sql"]
    assert '"loaded_%%" > %s' in captured["sql"]
    assert 'COUNT("growth_%%")' in captured["sql"]
    assert captured["parameters"] == (watermark.replace(tzinfo=None), datetime(2026, 12, 12))


def test_snowflake_increment_query_keeps_timestamp_nine_precision():
    connector = _snowflake()
    watermark = "2026-12-10 12:00:00.123456789"
    captured = {}

    def fetch_one(sql, parameters=None):
        captured.update(sql=sql, parameters=parameters)
        return {
            "increment_row_count": 1,
            "increment_watermark": "2026-12-10 12:00:00.123456790",
            "increment_null_count_0": 0,
        }

    connector._fetch_one = fetch_one
    stats = connector.get_table_stats(
        "events",
        [{"name": "loaded_at", "type": "TIMESTAMP_NTZ", "datetime_precision": 9}],
        freshness_column="loaded_at",
        after=watermark,
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert (
        'TO_VARCHAR(MAX("LOADED_AT"), \'YYYY-MM-DD HH24:MI:SS.FF9\') AS increment_watermark'
        in captured["sql"]
    )
    assert '"LOADED_AT" > CAST(%s AS TIMESTAMP_NTZ(9))' in captured["sql"]
    assert captured["parameters"] == (watermark, datetime(2026, 12, 12))
    assert '"LOADED_AT" <= CAST(%s AS TIMESTAMP_NTZ(9))' in captured["sql"]
    assert stats.watermark == "2026-12-10 12:00:00.123456790"


def test_snowflake_increment_query_formats_timezone_watermark_explicitly():
    connector = _snowflake()
    captured = {}

    def fetch_one(sql, parameters=None):
        captured.update(sql=sql, parameters=parameters)
        return {
            "increment_row_count": 1,
            "increment_watermark": "2026-12-10 12:00:00.123456790+00:00",
            "increment_null_count_0": 0,
        }

    connector._fetch_one = fetch_one
    connector.get_table_stats(
        "events",
        [{"name": "loaded_at", "type": "TIMESTAMP_TZ", "datetime_precision": 9}],
        freshness_column="loaded_at",
        after="2026-12-10 12:00:00.123456789+00:00",
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert (
        'TO_VARCHAR(MAX("LOADED_AT"), \'YYYY-MM-DD HH24:MI:SS.FF9TZH:TZM\') '
        "AS increment_watermark"
    ) in captured["sql"]
    assert '"LOADED_AT" > CAST(%s AS TIMESTAMP_TZ(9))' in captured["sql"]
    assert captured["parameters"] == (
        "2026-12-10 12:00:00.123456789+00:00",
        datetime(2026, 12, 12, tzinfo=timezone.utc),
    )


def test_bigquery_binds_each_parameter_by_position_with_its_type():
    from scherlok.connectors.bigquery import BigQueryConnector

    connector = BigQueryConnector("bigquery://project/dataset")
    captured = {}

    def query(sql, query_parameters=None):
        captured.update(sql=sql, query_parameters=query_parameters)
        return [{"table_rows": 1}]

    connector._query = query
    aware = datetime(2026, 12, 10, tzinfo=timezone.utc)
    values = (date(2026, 12, 10), aware, aware.replace(tzinfo=None), 7, Decimal("1.5"), "a")
    connector._fetch_one("SELECT 1 AS table_rows", values)

    assert [connector._parameter_placeholder(index) for index in range(2)] == ["@p0", "@p1"]
    assert captured["query_parameters"] == [
        ("p0", "DATE", values[0]),
        ("p1", "TIMESTAMP", values[1]),
        ("p2", "DATETIME", values[2]),
        ("p3", "INT64", 7),
        ("p4", "NUMERIC", Decimal("1.5")),
        ("p5", "STRING", "a"),
    ]


@pytest.mark.parametrize("value", [True, 1.5, None, b"x"])
def test_bigquery_refuses_a_parameter_it_has_no_type_for(value):
    from scherlok.connectors.bigquery import BigQueryConnector

    connector = BigQueryConnector("bigquery://project/dataset")
    connector._query = lambda *_args, **_kwargs: pytest.fail("query should not execute")

    with pytest.raises(TypeError, match="Unsupported query parameter type"):
        connector._fetch_one("SELECT @p0", (value,))


def test_duckdb_increment_watermark_preserves_nanoseconds():
    duckdb = pytest.importorskip("duckdb")
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect()
    connector._conn.execute("CREATE TABLE events (loaded_at TIMESTAMP_NS, amount DOUBLE)")
    connector._conn.execute(
        "INSERT INTO events VALUES "
        "('2026-12-10 12:00:00.123456789', 1.0), "
        "('2026-12-10 12:00:00.123456790', 3.0)"
    )
    columns = connector.get_columns("events")
    watermark = connector.get_latest_timestamp("events", "loaded_at", "TIMESTAMP_NS")
    assert watermark == "2026-12-10 12:00:00.12345679"

    stats = connector.get_table_stats(
        "events",
        columns,
        freshness_column="loaded_at",
        after="2026-12-10 12:00:00.123456789",
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert duckdb is not None
    assert stats.row_count == 1
    assert stats.watermark == watermark


def test_duckdb_increment_query_preserves_percent_identifiers():
    pytest.importorskip("duckdb")
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect()
    connector._conn.execute('CREATE TABLE "events%" ("loaded_%" DATE, "growth_%" DOUBLE)')
    connector._conn.execute(
        'INSERT INTO "events%" VALUES (DATE \'2026-12-10\', 2.0), '
        '(DATE \'2026-12-11\', 4.0)'
    )

    columns = connector.get_columns("events%")
    stats = connector.get_table_stats(
        "events%",
        columns,
        freshness_column="loaded_%",
        after=date(2026, 12, 10),
        until=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )

    assert stats.row_count == 1
    assert stats.columns["growth_%"]["mean"] == 4.0


def _postgres():
    from scherlok.connectors.postgres import PostgresConnector

    return PostgresConnector("postgresql://user:password@host/database")


def _snowflake():
    from scherlok.connectors.snowflake import SnowflakeConnector

    return SnowflakeConnector("snowflake://account/db/schema")
