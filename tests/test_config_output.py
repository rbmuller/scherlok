"""`scherlok config --output json`: is Scherlok set up, without the secret (#113).

The Claude Code hook asks this before running verify, so it can stay silent
when no connection is configured without reading ~/.scherlok itself.
"""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

import scherlok.config as config
from scherlok.cli import app
from scherlok.config import ENV_BASELINE_LOCKED, ENV_CONNECTION, ENV_STORE, ScherlokConfig

runner = CliRunner(env={"NO_COLOR": "1"})

SECRET = "hunter2"
SAVED = f"postgresql://alice:{SECRET}@db.example.com/shop"
FROM_ENV = f"duckdb:///tmp/warehouse.duckdb?motherduck_token={SECRET}"


def _config_json() -> dict:
    result = runner.invoke(app, ["config", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert SECRET not in result.output
    return json.loads(result.stdout)


def test_nothing_configured():
    assert _config_json() == {
        "connection_configured": False,
        "connection_source": None,
        "store": None,
        "baseline_locked": False,
        "tables": None,
        "theme": "auto",
    }


@pytest.mark.parametrize("theme", ["auto", "dark", "light"])
def test_theme_round_trip(theme):
    result = runner.invoke(app, ["config", "--theme", theme])
    assert result.exit_code == 0, result.output
    assert json.loads(config.CONFIG_FILE.read_text())["settings"]["theme"] == theme
    assert _config_json()["theme"] == theme
    summary = runner.invoke(app, ["config"])
    assert summary.exit_code == 0, summary.output
    assert f"Dashboard theme: {theme}" in summary.output


@pytest.mark.parametrize("args", [["--theme", "pink"], ["--theme", "auto", "--output", "json"]])
def test_rejected_theme_change_preserves_settings(args):
    result = runner.invoke(app, ["config", "--theme", "dark", "--baseline-locked"])
    assert result.exit_code == 0, result.output
    saved = config.CONFIG_FILE.read_bytes()
    assert runner.invoke(app, ["config", *args]).exit_code == 1
    assert config.CONFIG_FILE.read_bytes() == saved
    summary = _config_json()
    assert summary["theme"] == "dark"
    assert summary["baseline_locked"] is True


def test_a_saved_connection():
    ScherlokConfig(connection_string=SAVED).save()
    payload = _config_json()
    assert (payload["connection_configured"], payload["connection_source"]) == (True, "config")


def test_the_environment_wins_over_the_saved_connection(monkeypatch):
    ScherlokConfig(connection_string=SAVED).save()
    monkeypatch.setenv(ENV_CONNECTION, FROM_ENV)
    payload = _config_json()
    assert (payload["connection_configured"], payload["connection_source"]) == (True, "env")


def test_an_empty_variable_means_no_connection(monkeypatch):
    """As get_connection_string reads it: the variable, once set, hides the saved one."""
    ScherlokConfig(connection_string=SAVED).save()
    monkeypatch.setenv(ENV_CONNECTION, "")
    assert _config_json()["connection_configured"] is False


def test_store_and_lock(monkeypatch):
    monkeypatch.setenv(ENV_STORE, f"gs://reader:{SECRET}@bucket/scherlok/profiles.db")
    monkeypatch.setenv(ENV_BASELINE_LOCKED, "1")
    payload = _config_json()
    assert payload["store"] == "gs://reader:***@bucket/scherlok/profiles.db"
    assert payload["baseline_locked"] is True


def test_saved_tables():
    ScherlokConfig(
        connection_string=SAVED, settings={config.TABLES_SETTING: ["orders", "customers"]}
    ).save()
    assert _config_json()["tables"] == ["orders", "customers"]


@pytest.mark.parametrize("change", [["--store", "s3://b/p.db"], ["--baseline-locked"]])
def test_json_output_refuses_to_change_settings(change):
    result = runner.invoke(app, ["config", "--output", "json", *change])
    assert result.exit_code == 1
    assert not config.CONFIG_FILE.exists()


def test_invalid_output_value():
    result = runner.invoke(app, ["config", "--output", "yaml"])
    assert result.exit_code == 1
    assert "Invalid --output value 'yaml'" in result.output


def test_text_output_is_unchanged():
    result = runner.invoke(app, ["config"])
    assert result.exit_code == 0
    assert "Current store: local (~/.scherlok/)" in result.output
    assert "Baselines locked: no" in result.output
