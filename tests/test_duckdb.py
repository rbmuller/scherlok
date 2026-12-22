"""Tests for DuckDBConnector using a real in-memory DuckDB database."""

import importlib.util
import sys

import pytest

from scherlok.store.sqlite import RAW_VALUE_KEYS

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("duckdb") is None,
    reason="duckdb not installed",
)


class _CountingConnection:
    def __init__(self, connection):
        self.connection = connection
        self.queries = []

    def execute(self, sql, *args):
        self.queries.append(sql)
        return self.connection.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self.connection, name)


@pytest.fixture()
def connector():
    from scherlok.connectors.duckdb import DuckDBConnector

    c = DuckDBConnector("duckdb://:memory:")
    assert c.connect() is True
    return c


def test_connect_success_and_memory_forms():
    from scherlok.connectors.duckdb import DuckDBConnector

    c = DuckDBConnector("duckdb://:memory:")
    assert c.connect() is True

    c = DuckDBConnector("duckdb:///:memory:")
    assert c.connect() is True


def test_database_path_supported_forms():
    from scherlok.connectors.duckdb import DuckDBConnector

    cases = {
        ":memory:": ":memory:",
        "duckdb://:memory:": ":memory:",
        "duckdb:///:memory:": ":memory:",
        "duckdb:///path/to/file.db": "/path/to/file.db",
        "duckdb:///tmp/file.db?mode=ro": "/tmp/file.db",
    }
    for connection_string, path in cases.items():
        assert DuckDBConnector(connection_string)._database_path() == path


def test_two_slash_relative_url_raises():
    from scherlok.connectors.duckdb import DuckDBConnector

    for connection_string in ["duckdb://file.db", "duckdb://data/file.db"]:
        with pytest.raises(ValueError, match="Use 'duckdb:///path/to/file.db'"):
            DuckDBConnector(connection_string)._database_path()


def test_get_connector_returns_duckdb_connector():
    from scherlok.connectors import get_connector
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = get_connector("duckdb://:memory:")
    assert isinstance(connector, DuckDBConnector)


def test_connect_failure_sets_last_error(tmp_path):
    from scherlok.connectors.duckdb import DuckDBConnector

    missing_dir = tmp_path / "missing" / "database.duckdb"
    c = DuckDBConnector(f"duckdb:///{missing_dir.as_posix()}")

    assert c.connect() is False
    assert c.last_error


LOCK_HINT = "database is locked — close other DuckDB connections and retry"
PATH_HINT = "database path does not exist — check the path in your connection string"


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("IO Error: Permission denied", "permission denied — check database file permissions"),
        ("IO Error: Could not acquire database lock", LOCK_HINT),
        ("IO Error: Conflicting lock is held by another process", LOCK_HINT),
        ("IO Error: No such file or directory", PATH_HINT),
        ("IO Error: Directory does not exist", PATH_HINT),
        ("  Unexpected error\ninternal details", "Unexpected error"),
        ("  \n", "unknown error"),
    ],
)
def test_classify_error(message, expected):
    from scherlok.connectors.duckdb import DuckDBConnector

    assert DuckDBConnector._classify_error(message) == expected


def test_list_tables(connector):
    connector._conn.execute("CREATE TABLE users (id INTEGER)")
    connector._conn.execute("CREATE TABLE orders (id INTEGER)")

    assert connector.list_tables() == ["orders", "users"]


def test_list_tables_includes_created_view(connector):
    connector._conn.execute("CREATE TABLE users (id INTEGER)")
    connector._conn.execute("CREATE VIEW active_users AS SELECT * FROM users")

    assert connector.list_tables() == ["active_users", "users"]


def test_get_row_count(connector):
    connector._conn.execute("CREATE TABLE orders (id INTEGER)")
    connector._conn.execute("INSERT INTO orders VALUES (1), (2), (3)")

    assert connector.get_row_count("orders") == 3


def test_get_columns(connector):
    connector._conn.execute("CREATE TABLE users (id INTEGER NOT NULL, email VARCHAR, score DOUBLE)")

    columns = connector.get_columns("users")

    assert columns == [
        {"name": "id", "type": "INTEGER", "nullable": False},
        {"name": "email", "type": "VARCHAR", "nullable": True},
        {"name": "score", "type": "DOUBLE", "nullable": True},
    ]


def test_get_column_stats_numeric(connector):
    connector._conn.execute("CREATE TABLE measurements (value DOUBLE)")
    connector._conn.execute("INSERT INTO measurements VALUES (1.0), (2.0), (2.0), (NULL)")

    stats = connector.get_column_stats("measurements", "value")

    assert stats["null_count"] == 1
    assert stats["distinct_count"] == 2
    assert stats["mean"] == pytest.approx(5 / 3)
    assert stats["stddev"] is not None
    assert stats.keys().isdisjoint(RAW_VALUE_KEYS)


def test_get_column_stats_returns_no_column_values(connector):
    sentinel = "sentinel.person@example.invalid"
    connector._conn.execute("CREATE TABLE people (email VARCHAR, score DOUBLE)")
    connector._conn.execute(
        f"INSERT INTO people VALUES ('{sentinel}', 424242.125), ('{sentinel}', 868686.375), "
        "('other@example.invalid', 500000.0)"
    )

    email_stats = connector.get_column_stats("people", "email")
    score_stats = connector.get_column_stats("people", "score")

    assert email_stats == {"null_count": 0, "distinct_count": 2, "mean": None, "stddev": None}
    assert score_stats["mean"] == pytest.approx(597642.8333, rel=1e-6)
    assert score_stats.keys().isdisjoint(RAW_VALUE_KEYS)
    for value in (sentinel, "424242.125", "868686.375"):
        assert value not in repr(email_stats) + repr(score_stats)


def test_get_table_stats_preserves_profiles_with_one_query():
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect() is True
    try:
        connector._conn.execute("CREATE TABLE measurements (email VARCHAR, value DOUBLE)")
        connector._conn.execute(
            "INSERT INTO measurements VALUES "
            "('a@example.invalid', 1.0), ('a@example.invalid', 2.0), "
            "('b@example.invalid', 2.0), (NULL, NULL)"
        )
        columns = connector.get_columns("measurements")
        counted = _CountingConnection(connector._conn)
        connector._conn = counted

        stats = connector.get_table_stats("measurements", columns)

        assert stats == {
            "email": {"null_count": 1, "distinct_count": 2, "mean": None, "stddev": None},
            "value": {
                "null_count": 1,
                "distinct_count": 2,
                "mean": pytest.approx(5 / 3),
                "stddev": pytest.approx(1 / (3**0.5)),
            },
        }
        assert len(counted.queries) == 1
    finally:
        connector.close()


def test_get_table_stats_skips_numeric_list_columns_without_fallback():
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:")
    assert connector.connect() is True
    try:
        connector._conn.execute(
            "CREATE TABLE measurements (amounts DECIMAL(18, 3)[], amount DOUBLE)"
        )
        connector._conn.execute("INSERT INTO measurements VALUES ([1.25, 2.5], 5.0), (NULL, 7.0)")
        columns = connector.get_columns("measurements")
        list_type = next(column["type"] for column in columns if column["name"] == "amounts")
        assert "[" in list_type
        counted = _CountingConnection(connector._conn)
        connector._conn = counted

        stats = connector.get_table_stats("measurements", columns)

        assert stats["amounts"]["mean"] is None
        assert stats["amounts"]["stddev"] is None
        assert stats["amount"]["mean"] == 6.0
        assert len(counted.queries) == 1
        assert 'AVG("amounts")' not in counted.queries[0]
        assert 'AVG("amount")' in counted.queries[0]
    finally:
        connector.close()


def test_get_table_stats_keeps_valid_columns_when_nan_stddev_fails(connector):
    import duckdb

    connector._conn.execute("CREATE TABLE measurements (unstable DOUBLE, stable INTEGER)")
    connector._conn.execute(
        "INSERT INTO measurements VALUES (CAST('NaN' AS DOUBLE), 1), (CAST('NaN' AS DOUBLE), 3)"
    )

    connection = connector._conn

    class _NaNFailureConnection:
        def execute(self, sql, *args):
            if 'STDDEV_SAMP("unstable")' in sql:
                raise duckdb.OutOfRangeException("STDDEV_SAMP is out of range")
            return connection.execute(sql, *args)

        def __getattr__(self, name):
            return getattr(connection, name)

    connector._conn = _NaNFailureConnection()
    stats = connector.get_table_stats("measurements", connector.get_columns("measurements"))

    assert stats == {
        "unstable": {
            "null_count": 0,
            "distinct_count": 1,
            "mean": None,
            "stddev": None,
        },
        "stable": {
            "null_count": 0,
            "distinct_count": 2,
            "mean": pytest.approx(2.0),
            "stddev": pytest.approx(2**0.5),
        },
    }


def test_get_table_stats_includes_bignum_aggregates(connector):
    import duckdb

    try:
        connector._conn.execute("CREATE TABLE large_numbers (value BIGNUM)")
    except duckdb.Error as exc:
        pytest.skip(f"DuckDB does not support BIGNUM: {exc}")
    connector._conn.execute("INSERT INTO large_numbers VALUES (2), (3)")

    stats = connector.get_table_stats("large_numbers", connector.get_columns("large_numbers"))

    assert stats["value"] == {
        "null_count": 0,
        "distinct_count": 2,
        "mean": pytest.approx(2.5),
        "stddev": pytest.approx(2**-0.5),
    }


def test_get_table_stats_chunks_wide_tables(connector):
    columns_sql = ", ".join(f'"column_{index}" INTEGER' for index in range(51))
    values_sql = ", ".join("1" for _ in range(51))
    connector._conn.execute(f"CREATE TABLE wide ({columns_sql})")
    connector._conn.execute(f"INSERT INTO wide VALUES ({values_sql})")
    columns = connector.get_columns("wide")
    counted = _CountingConnection(connector._conn)
    connector._conn = counted

    stats = connector.get_table_stats("wide", columns)

    assert len(stats) == 51
    assert all(
        item == {"null_count": 0, "distinct_count": 1, "mean": 1.0, "stddev": None}
        for item in stats.values()
    )
    assert len(counted.queries) == 2
    connector.close()


def test_get_last_modified_returns_none(connector):
    assert connector.get_last_modified("orders") is None


@pytest.mark.parametrize("url", ["duckdb://md:my_db", "duckdb:///md:my_db"])
def test_motherduck_profiles_without_network(monkeypatch, url):
    import duckdb

    from scherlok.connectors import get_connector
    from scherlok.service import connection_scope

    local = duckdb.connect(":memory:")
    local.execute("CREATE TABLE orders AS SELECT 1 AS id")
    calls = []

    def connect(path):
        calls.append(path)
        return local

    monkeypatch.setenv("motherduck_token", "example-only")
    monkeypatch.setattr(duckdb, "connect", connect)
    connector = get_connector(url)
    try:
        assert connector.connect()
        assert calls == ["md:my_db?attach_mode=single"]
        assert connector.list_tables() == ["orders"]
        assert connector.get_row_count("orders") == 1
        assert connection_scope(url) == "duckdb:///md:my_db"
        assert connection_scope(url) != connection_scope("duckdb://md:other")
    finally:
        local.close()


@pytest.mark.parametrize(
    "url",
    [
        "duckdb://md:my_db",
        "duckdb://md:my_db?motherduck_token=secret",
        "duckdb:///md:my_db%3Fmotherduck_token=secret",
        "duckdb://md:my_db#secret",
        "duckdb://md:my_db/path",
        "duckdb:///md:",
        "duckdb://md:invalid.name",
        "duckdb://md:my_db?attach_mode=all",
    ],
)
def test_motherduck_rejects_missing_token_or_invalid_url(monkeypatch, url):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    monkeypatch.setattr(duckdb, "connect", lambda *_: pytest.fail("unexpected connection"))
    if url == "duckdb://md:my_db":
        monkeypatch.delenv("motherduck_token", raising=False)
    else:
        monkeypatch.setenv("motherduck_token", "example-only")
    connector = DuckDBConnector(url)
    assert not connector.connect()
    assert "motherduck_token" in connector.last_error
    assert "secret" not in connector.last_error
    if "invalid.name" in url:
        assert "ASCII" in connector.last_error


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("extension unavailable example-secret", "extension unavailable"),
        ("permission denied example-secret", "check database file permissions"),
        ("example-secret", "motherduck_token"),
    ],
)
def test_motherduck_driver_errors_hide_token(monkeypatch, message, expected):
    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector

    def fail(path):
        raise duckdb.Error(message)

    monkeypatch.setenv("motherduck_token", "example-secret")
    monkeypatch.setattr(duckdb, "connect", fail)
    connector = DuckDBConnector("duckdb://md:my_db")
    assert not connector.connect()
    assert expected in connector.last_error
    assert "example-secret" not in connector.last_error


@pytest.mark.skipif(sys.platform == "win32", reason="Windows file URLs tracked in #172")
def test_file_schemas_are_profiled_separately(tmp_path):
    from urllib.parse import quote

    import duckdb

    from scherlok.connectors.duckdb import DuckDBConnector
    from scherlok.service import connection_scope

    path = tmp_path / "warehouse #1.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute('CREATE SCHEMA "Dev space"')
        db.execute("CREATE TABLE main.items (id INTEGER)")
        db.execute('CREATE TABLE "Dev space".items (id INTEGER, value DOUBLE)')
        db.execute("INSERT INTO main.items VALUES (1)")
        db.execute('INSERT INTO "Dev space".items VALUES (1, 2.0), (2, 4.0)')
        db.execute('CREATE TABLE "Dev space"."a.b" (id INTEGER)')

    base = f"duckdb:///{quote(path.as_posix(), safe='/')}"
    dev_url = f"{base}/@schema/{quote('Dev space', safe='')}"
    assert connection_scope(base) != connection_scope(dev_url)
    main = DuckDBConnector(base)
    dev = DuckDBConnector(dev_url)
    try:
        assert main.connect() and dev.connect()
        assert main.list_tables() == ["items"]
        assert dev.list_tables() == ["a.b", "items"]
        assert dev.namespace().schema == "Dev space"
        assert dev.get_row_count("items") == 2
        assert main.get_row_count("items") == 1
        assert [c["name"] for c in dev.get_columns("items")] == ["id", "value"]
        assert dev.get_column_stats("items", "value")["mean"] == 3
        assert dev.get_table_stats("a.b", dev.get_columns("a.b"))["id"]["null_count"] == 0
        assert dev.get_column_type("items", "value") == "DOUBLE"
    finally:
        main.close()
        dev.close()


def test_in_memory_schema_marker_is_not_a_file():
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:/@schema/dev")
    assert connector._database_path() == ":memory:"
    assert connector.schema == "dev"


def test_in_memory_schema_is_used_for_queries():
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector("duckdb:///:memory:/@schema/dev")
    try:
        assert connector.connect()
        connector._conn.execute("CREATE SCHEMA dev")
        connector._conn.execute("CREATE TABLE dev.items AS SELECT 42 AS value")
        assert connector.list_tables() == ["items"]
        assert connector.get_row_count("items") == 1
        assert connector.get_column_stats("items", "value")["mean"] == 42
    finally:
        connector.close()


@pytest.mark.parametrize("url", ["duckdb://md:my_db", "duckdb:///md:my_db"])
def test_motherduck_schema_marker(url):
    from scherlok.connectors.duckdb import DuckDBConnector

    connector = DuckDBConnector(f"{url}/@schema/Dev%20space")
    assert connector._database_path() == "md:my_db"
    assert connector.schema == "Dev space"
    with pytest.raises(ValueError):
        DuckDBConnector(f"{url}/@schema/dev?token=secret")._database_path()


@pytest.mark.parametrize("url", ["duckdb://md:my_db", "duckdb:///md:my_db"])
def test_motherduck_schema_scope(url):
    from scherlok.service import connection_scope

    scope = connection_scope(f"{url}/@schema/Dev%20space")
    assert scope == "duckdb:///md:my_db/@schema/Dev%20space"
    assert scope == connection_scope("duckdb:///md:my_db/@schema/Dev%20space")
    assert scope != connection_scope("duckdb:///md:my_db")
    assert scope != connection_scope("duckdb://md:my_db/@schema/other")
