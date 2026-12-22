"""Tests for the Scherlok MCP server.

Strategy: drive the tools end-to-end against a real in-memory DuckDB
connection (shared across calls via a patched `get_connector`) so the
profile→detect→store wiring is exercised for real, not mocked. The protocol
layer is smoke-tested by building the server, and end-to-end by speaking
JSON-RPC over stdio to the installed `scherlok-mcp` entry point.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import shutil
import subprocess
import threading
import time

import pytest

from scherlok import __version__
from scherlok.mcp.server import SERVER_NAME

_HAS_DUCKDB = importlib.util.find_spec("duckdb") is not None
_HAS_MCP = importlib.util.find_spec("mcp") is not None

pytestmark = pytest.mark.skipif(not _HAS_DUCKDB, reason="duckdb not installed")

EXPECTED_TOOLS = {
    "contract",
    "list_tables", "investigate", "watch", "status", "history", "check", "verify", "reconcile",
}


@pytest.fixture()
def duck_connector():
    """A connected in-memory DuckDB connector with two seeded tables."""
    from scherlok.connectors.duckdb import DuckDBConnector

    conn = DuckDBConnector("duckdb:///:memory:")
    assert conn.connect() is True
    conn._conn.execute("CREATE TABLE orders (id INTEGER, amount DOUBLE)")
    conn._conn.execute("INSERT INTO orders VALUES (1, 10.0), (2, 20.0), (3, 30.0)")
    conn._conn.execute("CREATE TABLE users (id INTEGER, email VARCHAR)")
    conn._conn.execute("INSERT INTO users VALUES (1, 'a@x.com'), (2, 'b@x.com')")
    return conn


@pytest.fixture()
def wired(monkeypatch, tmp_path, duck_connector):
    """Point the server at the shared connector + an isolated profile store."""
    from scherlok import mcp as mcp_pkg  # noqa: F401
    from scherlok.mcp import server

    monkeypatch.setenv("SCHERLOK_CONNECTION", "duckdb:///:memory:")
    monkeypatch.setattr(server, "get_connector", lambda _cs: duck_connector)
    monkeypatch.setattr("scherlok.store.sqlite.PROFILES_DB", tmp_path / "profiles.db")
    # The tool's _connect() calls connect() again; on a :memory: DuckDB that
    # would replace the connection with a fresh empty DB and wipe the seeded
    # tables. The connector is already connected, so make re-connect a no-op.
    monkeypatch.setattr(duck_connector, "connect", lambda: True)
    return server


# ----- connection resolution ------------------------------------------------

def test_resolve_connection_raises_when_unset(monkeypatch):
    from scherlok.mcp import server

    monkeypatch.delenv("SCHERLOK_CONNECTION", raising=False)
    monkeypatch.setattr(
        "scherlok.config.ScherlokConfig.get_connection_string", lambda self: ""
    )
    with pytest.raises(server.ConnectionNotConfiguredError):
        server._resolve_connection()


# ----- list_tables ----------------------------------------------------------

def test_list_tables(wired):
    out = wired.list_tables()
    assert out["count"] == 2
    assert set(out["tables"]) == {"orders", "users"}
    assert out["truncated"] is False


# ----- investigate ----------------------------------------------------------

def test_investigate_all(wired):
    out = wired.investigate()
    assert out["profiled"] == 2
    rows = {t["table"]: t["row_count"] for t in out["tables"]}
    assert rows["orders"] == 3
    assert rows["users"] == 2


def test_investigate_subset(wired):
    out = wired.investigate(tables=["orders"])
    assert out["profiled"] == 1
    assert out["tables"][0]["table"] == "orders"


def test_investigate_unknown_table_raises(wired):
    with pytest.raises(ValueError, match="not found"):
        wired.investigate(tables=["ghost"])


# ----- watch ----------------------------------------------------------------

def test_watch_first_run_no_anomalies(wired):
    # First sighting establishes the baseline, and nothing in these clean
    # tables trips the new-table checks.
    out = wired.watch()
    assert out["anomaly_count"] == 0
    assert out["critical"] == 0
    assert out["tables_watched"] == 2


def test_watch_reports_a_new_empty_table_as_a_warning(wired, duck_connector):
    duck_connector._conn.execute("CREATE TABLE refunds (id INTEGER)")

    out = wired.watch(tables=["refunds"])

    assert out["warning"] == 1 and out["critical"] == 0
    assert out["anomalies"][0]["type"] == "empty_table"
    assert out["anomalies"][0]["severity"] == "WARNING"


def test_investigate_profiles_a_new_empty_table_silently(wired, duck_connector):
    duck_connector._conn.execute("CREATE TABLE refunds (id INTEGER)")

    out = wired.investigate(tables=["refunds"])

    assert out == {
        "profiled": 1,
        "tables": [{"table": "refunds", "row_count": 0, "baseline_updated": True}],
    }
    assert wired.history(days=1)["count"] == 0


def test_watch_detects_volume_drop_end_to_end(wired, duck_connector):
    # Baseline, then delete most rows so the next watch sees a volume drop.
    wired.investigate(tables=["orders"])
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")  # 3 -> 1 row

    out = wired.watch(tables=["orders"])

    assert out["anomaly_count"] >= 1
    assert out["critical"] >= 1
    a = out["anomalies"][0]
    assert a["table"] == "orders"
    assert a["severity"] == "CRITICAL"  # serialized to bare name, not "Severity.CRITICAL"
    assert "type" in a and "message" in a


# ----- status ---------------------------------------------------------------

def test_status_redacts_and_counts(wired, monkeypatch):
    monkeypatch.setenv("SCHERLOK_CONNECTION", "postgresql://alice:secret@h/db")
    out = wired.status()
    assert "secret" not in out["connection"]
    assert "***" in out["connection"]
    assert out["tables_visible"] == 2
    assert out["anomalies_last_30d"] == 0


# ----- history --------------------------------------------------------------

def test_history_reads_store(wired, duck_connector):
    wired.investigate(tables=["orders"])
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")
    wired.watch(tables=["orders"])  # persists anomalies

    out = wired.history(days=30)
    assert out["count"] >= 1
    assert out["days"] == 30
    assert all("severity" in a for a in out["anomalies"])


def test_tools_keep_each_connection_apart(wired, duck_connector, monkeypatch):
    wired.investigate(tables=["orders"])
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")
    assert wired.watch(tables=["orders"])["critical"] >= 1

    # Same table name, another database: no baseline and no history of its own.
    other = "duckdb:///other.duckdb"
    monkeypatch.setattr(duck_connector, "connection_string", other)
    monkeypatch.setenv("SCHERLOK_CONNECTION", other)

    assert wired.history()["count"] == 0
    assert wired.verify(tables=["orders"])["tables_without_baseline"] == ["orders"]


# ----- check ----------------------------------------------------------------

def test_check_passes_when_clean(wired):
    out = wired.check()
    assert out["passed"] is True
    assert out["critical"] == 0


def test_check_fails_on_critical(wired, duck_connector):
    wired.investigate()
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")
    out = wired.check(fail_on="critical")
    assert out["passed"] is False
    assert out["critical"] >= 1


def test_check_invalid_fail_on_raises(wired):
    with pytest.raises(ValueError, match="critical.*warning|fail_on"):
        wired.check(fail_on="banana")


def test_check_fail_on_warning_fails_on_a_warning(wired, duck_connector):
    wired.investigate()
    duck_connector._conn.execute("DELETE FROM orders WHERE id = 3")  # 3 -> 2 rows: WARNING

    # check() saves what it sees, so a second check would compare against the
    # broken state; the read-only verify() shows the lenient verdict instead.
    lenient = wired.verify(fail_on="critical")
    strict = wired.check(fail_on="WARNING")

    assert lenient["passed"] is True
    assert lenient["warning"] >= 1
    assert strict["passed"] is False
    assert strict["fail_on"] == "warning"
    assert strict["critical"] == 0


# ----- verify ---------------------------------------------------------------

def _store_row_counts(tmp_path) -> dict[str, int]:
    import sqlite3

    conn = sqlite3.connect(tmp_path / "profiles.db")
    try:
        return {
            name: conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            for name in ("profiles", "anomalies")
        }
    finally:
        conn.close()


def test_verify_fails_the_same_way_on_every_retry_and_saves_nothing(
    wired, duck_connector, tmp_path
):
    wired.investigate(tables=["orders"])
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")  # 3 -> 1 row
    before = _store_row_counts(tmp_path)

    runs = [wired.verify(tables=["orders"]) for _ in range(3)]

    assert runs[0]["passed"] is False
    assert runs[0]["critical"] >= 1
    assert runs[0]["anomalies"][0]["severity"] == "CRITICAL"
    assert runs[1] == runs[0] and runs[2] == runs[0]
    assert _store_row_counts(tmp_path) == before


def test_verify_lists_tables_without_baseline_apart(wired):
    wired.investigate(tables=["orders"])

    out = wired.verify()

    assert out["passed"] is True
    assert out["tables_verified"] == ["orders"]
    assert out["tables_without_baseline"] == ["users"]
    assert out["truncated"] is False


def test_verify_fails_on_a_named_new_empty_table(wired, duck_connector):
    duck_connector._conn.execute("CREATE TABLE refunds (id INTEGER)")

    named = wired.verify(tables=["refunds"])
    unnamed = wired.verify()

    assert named["passed"] is False
    assert named["anomalies"][0]["type"] == "empty_table"
    assert named["anomalies"][0]["severity"] == "CRITICAL"
    assert unnamed["passed"] is True
    assert unnamed["warning"] == 1


def test_verify_payload_shape(wired):
    wired.investigate()

    out = wired.verify(fail_on="warning")

    assert set(out) == {
        "passed", "fail_on", "against", "ignored", "tables_verified", "tables_without_baseline",
        "anomaly_count", "critical", "warning", "info", "anomalies", "truncated",
    }
    assert out["fail_on"] == "warning"


def test_verify_caps_anomalies(wired, duck_connector, monkeypatch):
    wired.investigate()
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")
    duck_connector._conn.execute("DELETE FROM users WHERE id > 1")
    monkeypatch.setitem(wired._VERIFY_CAPS, "anomalies", 1)

    out = wired.verify()

    assert out["anomaly_count"] >= 2
    assert len(out["anomalies"]) == 1
    assert out["truncated"] is True


def test_watch_check_and_verify_record_one_run_each(wired, duck_connector, tmp_path):
    from scherlok.store.sqlite import ProfileStore

    wired.watch()  # first sighting: no anomalies, still a run
    duck_connector._conn.execute("DELETE FROM orders WHERE id > 1")
    wired.verify(fail_on="warning")
    wired.check()

    runs = ProfileStore(db_path=tmp_path / "profiles.db").get_runs()
    assert [(r["command"], r["fail_on"], r["passed"]) for r in runs] == [
        ("mcp:check", "critical", False),
        ("mcp:verify", "warning", False),
        ("mcp:watch", "critical", True),
    ]
    assert runs[2]["tables"] == ["orders", "users"]
    check_run_id = runs[0]["run_id"]
    assert {row[0] for row in _store_rows(tmp_path, "SELECT run_id FROM anomalies")} == {
        check_run_id
    }


def _store_rows(tmp_path, sql: str) -> list[tuple]:
    import sqlite3

    conn = sqlite3.connect(tmp_path / "profiles.db")
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def test_verify_unknown_table_raises(wired):
    with pytest.raises(ValueError, match="not found"):
        wired.verify(tables=["ghost"])


def test_verify_invalid_fail_on_raises_before_connecting(wired, monkeypatch):
    monkeypatch.setattr(wired, "_connect", lambda: pytest.fail("must not connect"))
    with pytest.raises(ValueError, match="fail_on"):
        wired.verify(fail_on="banana")


# ----- verify against another database (#110) --------------------------------

PRODUCTION_SCOPE = "duckdb:///prod.duckdb"
SECRET = "S3CRET-pw"


def _learn_production_orders(tmp_path) -> None:
    """Production's `orders` baseline in the shared store, with a `note` column
    the connection's `orders` (the build to check) lacks."""
    from scherlok.connectors.duckdb import DuckDBConnector
    from scherlok.service import profile_and_detect
    from scherlok.store.sqlite import ProfileStore

    production = DuckDBConnector("duckdb:///:memory:")
    assert production.connect() is True
    production._conn.execute("CREATE TABLE orders (id INTEGER, amount DOUBLE, note VARCHAR)")
    production._conn.execute("INSERT INTO orders SELECT i, i * 10.0, 'n' FROM range(1, 31) t(i)")
    store = ProfileStore(db_path=tmp_path / "profiles.db", scope=PRODUCTION_SCOPE)
    profile_and_detect(production, store, "orders")
    store.close()


def test_verify_against_compares_with_the_other_databases_baseline(wired, tmp_path):
    from scherlok.store.sqlite import ProfileStore

    _learn_production_orders(tmp_path)
    before = _store_row_counts(tmp_path)

    sampled = wired.verify(tables=["orders"], against=PRODUCTION_SCOPE, ignore=["volume"])
    unsampled = wired.verify(tables=["orders"], against=PRODUCTION_SCOPE)

    assert sampled["passed"] is False
    assert [(a["type"], a["column"]) for a in sampled["anomalies"]] == [("column_removed", "note")]
    assert sampled["against"] == PRODUCTION_SCOPE and sampled["ignored"] == ["volume"]
    assert sampled["tables_verified"] == ["orders"]
    assert "volume_drop" in {a["type"] for a in unsampled["anomalies"]}  # 30 -> 3 rows
    assert _store_row_counts(tmp_path) == before
    runs = ProfileStore(db_path=tmp_path / "profiles.db").get_runs()
    assert [(r["command"], r["scope"], r["against"], r["ignored"]) for r in runs] == [
        ("mcp:verify", "duckdb:///:memory:", PRODUCTION_SCOPE, []),
        ("mcp:verify", "duckdb:///:memory:", PRODUCTION_SCOPE, ["volume"]),
    ]


@pytest.mark.parametrize(
    ("against", "suggested"),
    [
        (f"postgresql://alice:{SECRET}@db.example.com:5432/shop", "postgresql://db.example.com/shop"),
        (f"duckdb:///prod.duckdb?motherduck_token={SECRET}", PRODUCTION_SCOPE),
        ("postgres://db.example.com/shop", "postgresql://db.example.com/shop"),
    ],
)
def test_verify_against_takes_a_scope_never_a_connection_string(
    wired, monkeypatch, against, suggested
):
    monkeypatch.setattr(wired, "_connect", lambda: pytest.fail("must not connect"))

    with pytest.raises(ValueError) as refused:
        wired.verify(against=against)

    assert SECRET not in str(refused.value)
    assert str(refused.value).endswith(f"use {suggested}")


def test_verify_against_refuses_bad_input_before_connecting(wired, monkeypatch):
    monkeypatch.setattr(wired, "_connect", lambda: pytest.fail("must not connect"))

    with pytest.raises(ValueError, match="scope or a connection string"):
        wired.verify(against="production")
    with pytest.raises(ValueError, match="Unknown check to ignore"):
        wired.verify(ignore=["freshness"])


def test_verify_against_a_scope_without_baseline_raises(wired):
    with pytest.raises(ValueError, match="No baseline for duckdb:///prod.duckdb"):
        wired.verify(against=PRODUCTION_SCOPE)


# ----- protocol smoke test --------------------------------------------------

@pytest.mark.skipif(not _HAS_MCP, reason="mcp not installed")
def test_build_server_registers_all_tools():
    from scherlok.mcp.server import build_server

    server = build_server()
    tools = asyncio.run(server.list_tools())
    names = {t.name for t in tools}
    assert names == EXPECTED_TOOLS


# --- stdio transport -------------------------------------------------------
#
# The tests above call the tool functions directly. This one runs the published
# entry point the way an MCP client (Claude Desktop, mcp-proxy, a registry's
# health check) does: spawn `scherlok-mcp`, speak JSON-RPC over stdio, and read
# back what the server advertises about itself.

SERVER_COMMAND = shutil.which("scherlok-mcp")

HANDSHAKE = [
    {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "scherlok-tests", "version": "1"},
        },
    },
    {"jsonrpc": "2.0", "method": "notifications/initialized"},
    {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
]


HANDSHAKE_TIMEOUT_SECONDS = 60


def _speak_stdio(command: str, messages: list[dict], expect_id: int, env: dict) -> dict:
    """Send `messages` to an MCP server over stdio; return replies keyed by id.

    stdout is drained on a thread and stdin is held open until the awaited
    reply arrives: closing it right after writing races the server's shutdown
    on EOF, which can cut off the last reply.
    """
    replies: dict[int, dict] = {}
    process = subprocess.Popen(  # noqa: S603 - fixed command from shutil.which
        [command],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )

    def drain() -> None:
        for line in process.stdout:
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                continue
            if "id" in message:
                replies[message["id"]] = message

    reader = threading.Thread(target=drain, daemon=True)
    reader.start()
    try:
        for message in messages:
            process.stdin.write(json.dumps(message) + "\n")
        process.stdin.flush()

        deadline = time.monotonic() + HANDSHAKE_TIMEOUT_SECONDS
        while expect_id not in replies and time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.05)
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
        reader.join(timeout=10)

    assert replies, f"no JSON-RPC replies: stderr={process.stderr.read()!r}"
    return replies


@pytest.mark.skipif(not _HAS_MCP, reason="mcp not installed")
@pytest.mark.skipif(SERVER_COMMAND is None, reason="scherlok-mcp console script not installed")
def test_stdio_handshake_advertises_version_and_tools(tmp_path):
    """A client that speaks stdio gets a named, versioned server and every tool.

    Regression for two failures that only surface over the wire: an empty
    `serverInfo.version` (the package version was never passed to the server),
    and an `mcp` release whose server class moved, which makes the process die
    on startup instead of answering.
    """
    replies = _speak_stdio(
        SERVER_COMMAND,
        HANDSHAKE,
        expect_id=2,
        env={
            **os.environ,
            "SCHERLOK_CONNECTION": "duckdb:///:memory:",
            "HOME": str(tmp_path),
        },
    )

    server_info = replies[1]["result"]["serverInfo"]
    assert server_info["name"] == SERVER_NAME
    assert server_info["version"] == __version__, "serverInfo must carry the package version"

    assert {tool["name"] for tool in replies[2]["result"]["tools"]} == EXPECTED_TOOLS
