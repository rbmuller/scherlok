"""Tests for the Scherlok CLI."""

import json
import re
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from scherlok.cli import app

runner = CliRunner(env={"NO_COLOR": "1"})

# Rich emits bold/dim styling via ANSI even when NO_COLOR strips colors, and
# CI runners typically have TERM=xterm so terminal-detection keeps styling on.
# Strip before substring assertions on help output.
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def test_version_command():
    """Test that version command outputs the version string."""
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    from scherlok import __version__
    assert __version__ in result.output


def test_help_shows_all_commands():
    """Test that help text lists all expected commands."""
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    for cmd in ["connect", "investigate", "watch", "check", "report", "status", "version"]:
        assert cmd in result.output


def test_connect_help():
    """Test that connect command has help text."""
    result = runner.invoke(app, ["connect", "--help"])
    assert result.exit_code == 0
    assert "connection" in result.output.lower()


def test_connect_no_args_lists_examples():
    """`scherlok connect` with no args prints an example per adapter and exits 0.

    Regression for #23 — previously Typer rejected the missing argument with
    exit code 2, which is unfriendly for a first-time user trying to discover
    what a connection string even looks like.
    """
    result = runner.invoke(app, ["connect"])
    assert result.exit_code == 0, (
        f"expected exit 0 for `scherlok connect` (no args), got "
        f"{result.exit_code}: {result.output!r}"
    )
    output = result.output
    # One example per supported adapter
    assert "postgresql://" in output
    assert "bigquery://" in output
    assert "snowflake://" in output
    # Each adapter is labelled
    assert "postgres" in output.lower()
    assert "bigquery" in output.lower()
    assert "snowflake" in output.lower()


def test_connect_no_args_examples_use_canonical_formats():
    """The printed examples must match the format each connector actually parses.

    BigQueryConnector requires `bigquery://project/dataset` and
    SnowflakeConnector requires `snowflake://account/database/schema`.
    A help message that ships invalid examples is worse than no help at all.
    """
    from scherlok.cli import CONNECT_EXAMPLES

    examples = dict(CONNECT_EXAMPLES)
    assert examples["duckdb"] == "duckdb:///path/to/file.db"
    assert examples["motherduck"] == "duckdb://md:my_db"
    bq = examples["bigquery"]
    sf = examples["snowflake"]

    # BigQuery: bigquery://<project>/<dataset> => 2 path parts
    bq_parts = bq.replace("bigquery://", "").strip("/").split("/")
    assert len(bq_parts) >= 2, f"bigquery example missing dataset: {bq}"

    # Snowflake: snowflake://<account>/<database>/<schema> => 3 path parts
    sf_parts = sf.replace("snowflake://", "").strip("/").split("/")
    assert len(sf_parts) >= 3, f"snowflake example missing database/schema: {sf}"


def test_connect_with_argument_still_attempts_connection():
    """Happy-path regression: passing a connection string must still try to connect.

    Uses an obviously-bogus postgres URL so we don't hit a real database;
    the assertion is that the code path goes through `get_connector` and
    fails-to-connect (exit 1), NOT through the no-args examples branch
    (which would exit 0).
    """
    result = runner.invoke(app, ["connect", "postgresql://nobody:nobody@127.0.0.1:1/none"])
    # Either exit 1 (connection failed, expected) or exit 0 if a real DB
    # somehow listens at 127.0.0.1:1 (it doesn't). The point is: the examples
    # banner must NOT appear -- that would mean the no-args branch swallowed
    # the explicit argument.
    assert "Examples for each supported adapter" not in result.output


def test_investigate_help():
    """Test that investigate command has help text."""
    result = runner.invoke(app, ["investigate", "--help"])
    assert result.exit_code == 0


def test_watch_help():
    """Test that watch command has help text."""
    result = runner.invoke(app, ["watch", "--help"])
    assert result.exit_code == 0


def test_check_help():
    """Test that check command has help text."""
    result = runner.invoke(app, ["check", "--help"])
    assert result.exit_code == 0


def test_check_and_ci_share_options():
    """Test that check and ci expose the same CI options."""
    ci_help = ANSI_RE.sub("", runner.invoke(app, ["ci", "--help"]).output)
    check_help = ANSI_RE.sub("", runner.invoke(app, ["check", "--help"]).output)

    for option in ["--fail-on", "--webhook", "--email"]:
        assert option in ci_help
        assert option in check_help


def test_report_help():
    """Test that report command has help text."""
    result = runner.invoke(app, ["report", "--help"])
    assert result.exit_code == 0


def test_status_help():
    """Test that status command has help text."""
    result = runner.invoke(app, ["status", "--help"])
    assert result.exit_code == 0
    assert "--output" in ANSI_RE.sub("", result.output)


def test_history_help_shows_output_flag():
    result = runner.invoke(app, ["history", "--help"])
    assert result.exit_code == 0
    assert "--output" in ANSI_RE.sub("", result.output)


def _mock_connector(tables=None, row_count=100, columns=None):
    c = MagicMock()
    c.list_tables.return_value = tables or ["users"]
    c.get_row_count.return_value = row_count
    c.get_columns.return_value = columns or [
        {"name": "id", "type": "integer", "nullable": False},
    ]
    c.get_last_modified.return_value = None
    return c


class TestStatusJson:
    def test_produces_valid_json_array(self):
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="healthy"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 100, "timestamp": "2026-08-31T12:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {}

            result = runner.invoke(app, ["status", "--output", "json"])

        assert result.exit_code == 0
        data = json.loads(result.output)
        assert isinstance(data, list)
        assert len(data) == 1
        assert data[0] == {
            "table": "users",
            "rows": 100,
            "columns": 1,
            "status": "healthy",
            "last_profiled": "2026-08-31T12:00:00+00:00",
            "last_anomaly": None,
        }

    def test_unprofiled_table_has_null_fields(self):
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="unknown"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.return_value = None
            store.get_latest_anomaly_per_table.return_value = {}

            result = runner.invoke(app, ["status", "--output", "json"])

        data = json.loads(result.output)
        assert data[0]["rows"] is None
        assert data[0]["columns"] is None
        assert data[0]["last_profiled"] is None
        assert data[0]["status"] == "unknown"
        assert data[0]["last_anomaly"] is None

    def test_multiple_tables(self):
        connector = _mock_connector(tables=["orders", "users"])
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", side_effect=["critical", "healthy"]),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 50, "timestamp": "2026-08-30T00:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}, {"name": "name"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {}

            result = runner.invoke(app, ["status", "--output", "json"])

        data = json.loads(result.output)
        assert len(data) == 2
        assert data[0]["table"] == "orders"
        assert data[0]["status"] == "critical"
        assert data[1]["table"] == "users"
        assert data[1]["status"] == "healthy"

    def test_text_mode_still_works(self):
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="healthy"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 100, "timestamp": "2026-08-31T12:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {}

            result = runner.invoke(app, ["status"])

        assert result.exit_code == 0
        output = ANSI_RE.sub("", result.output)
        assert "Table Health" in output
        assert "users" in output
        assert "Last Anomaly" in output

    def test_json_includes_last_anomaly(self):
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="critical"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 100, "timestamp": "2026-08-31T12:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {
                "users": {
                    "type": "volume_drop",
                    "severity": "CRITICAL",
                    "detected_at": "2026-08-31T10:00:00+00:00",
                }
            }

            result = runner.invoke(app, ["status", "--output", "json"])

        assert result.exit_code == 0
        data = json.loads(result.output)
        assert data[0]["last_anomaly"] == {
            "type": "volume_drop",
            "severity": "CRITICAL",
            "detected_at": "2026-08-31T10:00:00+00:00",
        }
        assert data[0]["table"] == "users"
        assert data[0]["status"] == "critical"

    @pytest.mark.parametrize(
        "severity", ["INFO", "WARNING", "CRITICAL", "UNRECOGNIZED", "[bold]UNKNOWN[/bold]"]
    )
    def test_text_shows_last_anomaly_severity_and_age(self, severity):
        from datetime import datetime, timedelta, timezone

        detected_at = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="critical"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 100, "timestamp": "2026-08-31T12:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {
                "users": {
                    "type": "volume_drop",
                    "severity": severity,
                    "detected_at": detected_at,
                }
            }

            result = runner.invoke(
                app, ["status"], env={"NO_COLOR": "1", "COLUMNS": "200"}
            )

        assert result.exit_code == 0
        output = ANSI_RE.sub("", result.output)
        assert "Last Anomaly" in output
        assert f"{severity} volume_drop · 2h ago" in output

    def test_text_leaves_last_anomaly_empty_without_anomalies(self):
        connector = _mock_connector()
        with (
            patch("scherlok.cli._get_connector_or_exit", return_value=connector),
            patch("scherlok.cli.ProfileStore") as mock_store_cls,
            patch("scherlok.cli._table_health", return_value="healthy"),
        ):
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_latest_profile.side_effect = lambda _t, pt: {
                "volume": {"row_count": 100, "timestamp": "2026-08-31T12:00:00+00:00"},
                "schema": {"columns": [{"name": "id"}]},
            }.get(pt)
            store.get_latest_anomaly_per_table.return_value = {}

            result = runner.invoke(app, ["status"])

        assert result.exit_code == 0
        output = ANSI_RE.sub("", result.output)
        assert "Last Anomaly" in output
        assert "ago" not in output

    def test_invalid_output_value_exits_1(self):
        result = runner.invoke(app, ["status", "--output", "xml"])
        assert result.exit_code == 1


def test_relative_age_formats_minutes_hours_days():
    from datetime import datetime, timezone

    from scherlok.cli import _relative_age

    now = datetime(2026, 9, 1, 12, 0, 0, tzinfo=timezone.utc)
    assert _relative_age("2026-09-01T11:59:30+00:00", now) == "just now"
    assert _relative_age("2026-09-01T11:15:00+00:00", now) == "45m ago"
    assert _relative_age("2026-09-01T10:00:00+00:00", now) == "2h ago"
    assert _relative_age("2026-08-29T12:00:00+00:00", now) == "3d ago"


def test_relative_age_clamps_future_timestamps():
    from datetime import datetime, timezone

    from scherlok.cli import _relative_age

    now = datetime(2026, 9, 1, 12, 0, 0, tzinfo=timezone.utc)
    assert _relative_age("2026-09-01T13:00:00+00:00", now) == "just now"


class TestHistoryJson:
    def test_produces_valid_json_array(self):
        with patch("scherlok.cli.ProfileStore") as mock_store_cls:
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_anomaly_history.return_value = [
                {
                    "table": "users",
                    "type": "volume_drop",
                    "severity": "CRITICAL",
                    "message": "Row count dropped 50%",
                    "detected_at": "2026-08-31T00:00:00+00:00",
                },
            ]

            result = runner.invoke(app, ["history", "--output", "json"])

        assert result.exit_code == 0
        data = json.loads(result.output)
        assert len(data) == 1
        assert data[0]["severity"] == "CRITICAL"
        assert data[0]["table"] == "users"
        assert data[0]["type"] == "volume_drop"
        assert data[0]["detected_at"] == "2026-08-31T00:00:00+00:00"

    def test_empty_history_returns_empty_array(self):
        with patch("scherlok.cli.ProfileStore") as mock_store_cls:
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_anomaly_history.return_value = []

            result = runner.invoke(app, ["history", "--output", "json"])

        assert result.exit_code == 0
        assert json.loads(result.output) == []

    def test_respects_days_flag(self):
        with patch("scherlok.cli.ProfileStore") as mock_store_cls:
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_anomaly_history.return_value = []

            runner.invoke(app, ["history", "--days", "7", "--output", "json"])

        store.get_anomaly_history.assert_called_once_with(days=7)

    def test_text_mode_still_works(self):
        with patch("scherlok.cli.ProfileStore") as mock_store_cls:
            store = MagicMock()
            mock_store_cls.return_value = store
            store.get_anomaly_history.return_value = [
                {
                    "table": "users",
                    "type": "volume_drop",
                    "severity": "CRITICAL",
                    "message": "Row count dropped",
                    "detected_at": "2026-08-31T12:00:00+00:00",
                },
            ]

            result = runner.invoke(app, ["history"])

        assert result.exit_code == 0
        output = ANSI_RE.sub("", result.output)
        assert "Anomaly History" in output
        assert "users" in output

    def test_invalid_output_value_exits_1(self):
        result = runner.invoke(app, ["history", "--output", "xml"])
        assert result.exit_code == 1

def test_report_json_emits_only_structured_records():
    profiles = {
        ("orders", "volume"): {"row_count": 14},
        ("orders", "schema"): {"columns": [{"name": "id", "type": "INTEGER"}]},
        ("orders", "freshness"): {"hours_since_update": 3.0},
        ("users", "volume"): {"row_count": 5},
    }
    with (
        patch("scherlok.cli.ProfileStore") as store_cls,
        patch("scherlok.cli._get_connector_or_exit") as get_connector,
        patch("scherlok.cli.print_profile_summary") as text_renderer,
    ):
        get_connector.return_value.list_tables.return_value = ["orders", "users"]
        store = store_cls.return_value
        store.get_latest_profile.side_effect = (
            lambda table, kind: profiles.get((table, kind))
        )
        store.get_anomaly_history.return_value = [
            {"table": "orders", "type": "volume_drop"},
            {"table": "orders", "type": "schema_change"},
            {"table": "other", "type": "volume_drop"},
        ]

        result = runner.invoke(app, ["report", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {
            "table": "orders",
            "volume": {"row_count": 14},
            "schema": {"columns": [{"name": "id", "type": "INTEGER"}]},
            "freshness": {"hours_since_update": 3.0},
            "anomaly_count": 2,
        },
        {
            "table": "users",
            "volume": {"row_count": 5},
            "schema": None,
            "freshness": None,
            "anomaly_count": 0,
        },
    ]
    text_renderer.assert_not_called()


def test_report_json_empty_database_returns_empty_array():
    with (
        patch("scherlok.cli.ProfileStore"),
        patch("scherlok.cli._get_connector_or_exit") as get_connector,
    ):
        get_connector.return_value.list_tables.return_value = []
        result = runner.invoke(app, ["report", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


def test_report_rejects_invalid_output_format():
    result = runner.invoke(app, ["report", "--output", "yaml"])
    assert result.exit_code == 1
    assert "Invalid --output value 'yaml'. Use 'text' or 'json'." in result.output


def test_report_text_mode_preserves_summary_renderer():
    with (
        patch("scherlok.cli.ProfileStore") as store_cls,
        patch("scherlok.cli._get_connector_or_exit") as get_connector,
        patch("scherlok.cli.print_profile_summary") as renderer,
    ):
        get_connector.return_value.list_tables.return_value = ["orders"]
        store = store_cls.return_value
        store.get_latest_profile.side_effect = (
            lambda table, kind: {
                "volume": {"row_count": 9},
                "schema": None,
                "freshness": None,
            }[kind]
        )
        store.get_anomaly_history.return_value = [{"table": "orders", "type": "volume_drop"}]
        result = runner.invoke(app, ["report"])

    assert result.exit_code == 0, result.output
    renderer.assert_called_once_with(
        "orders", {"row_count": 9}, None, None, anomaly_count=1
    )

