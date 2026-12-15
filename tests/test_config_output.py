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


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("auto", "auto"), ("dark", "dark"), ("light", "light"), ("Dark", "dark")],
)
def test_theme_round_trip(raw, expected):
    result = runner.invoke(app, ["config", "--theme", raw])
    assert result.exit_code == 0, result.output
    assert f"Dashboard theme set to: {expected}" in result.output
    assert json.loads(config.CONFIG_FILE.read_text())["settings"]["theme"] == expected
    assert _config_json()["theme"] == expected
    summary = runner.invoke(app, ["config"])
    assert summary.exit_code == 0, summary.output
    assert f"Dashboard theme: {expected}" in summary.output


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        ({}, "auto"),
        ({"theme": None}, "auto"),
        ({"theme": "Dark"}, "dark"),
        ({"theme": " LIGHT "}, "light"),
        ({"theme": "AUTO"}, "auto"),
    ],
)
def test_saved_theme_defaults_and_normalizes(settings, expected):
    config.SCHERLOK_DIR.mkdir()
    config.CONFIG_FILE.write_text(json.dumps({"settings": settings}))
    assert _config_json()["theme"] == expected
    summary = runner.invoke(app, ["config"])
    assert summary.exit_code == 0, summary.output
    assert f"Dashboard theme: {expected}" in summary.output


@pytest.mark.parametrize(
    "args",
    [
        ["--theme", "pink"],
        ["--theme", "pink", "--store", "s3://new-bucket/profiles.db"],
        ["--store", "s3://new-bucket/profiles.db", "--theme", "pink"],
        ["--theme", "pink", "--no-baseline-locked"],
        ["--theme", "auto", "--output", "json"],
    ],
)
def test_rejected_theme_change_preserves_settings(args):
    result = runner.invoke(
        app,
        [
            "config",
            "--theme",
            "dark",
            "--store",
            "s3://old-bucket/profiles.db",
            "--baseline-locked",
        ],
    )
    assert result.exit_code == 0, result.output
    saved = config.CONFIG_FILE.read_bytes()
    rejected = runner.invoke(app, ["config", *args])
    assert rejected.exit_code == 1
    if "pink" in args:
        assert "pink" in rejected.output
    assert config.CONFIG_FILE.read_bytes() == saved
    summary = _config_json()
    assert summary["theme"] == "dark"
    assert summary["store"] == "s3://old-bucket/profiles.db"
    assert summary["baseline_locked"] is True


def test_rejected_theme_with_store_does_not_create_config_file():
    result = runner.invoke(
        app, ["config", "--store", "s3://new-bucket/profiles.db", "--theme", "pink"]
    )
    assert result.exit_code == 1
    assert "pink" in result.output
    assert not config.CONFIG_FILE.exists()


@pytest.mark.parametrize("bad_theme", ["[bold red]pink[/bold red]", "[/red]pink"])
def test_config_theme_escapes_rich_markup(bad_theme):
    result = runner.invoke(app, ["config", "--theme", bad_theme])
    assert result.exit_code == 1
    assert bad_theme in result.output
    assert not config.CONFIG_FILE.exists()


@pytest.mark.parametrize(
    "saved_theme",
    [
        "pink",
        "",
        123,
        True,
        False,
        ["dark"],
        {"mode": "dark"},
        "[bold]pink[/bold]",
        "[/red]pink",
        "[/yellow]pink",
    ],
)
def test_invalid_saved_theme_reported_in_text_and_preserved_in_json(saved_theme):
    config.SCHERLOK_DIR.mkdir()
    config.CONFIG_FILE.write_text(
        json.dumps(
            {
                "connection_string": SAVED,
                "settings": {
                    "store": "s3://bucket/profiles.db",
                    "baseline_locked": True,
                    "tables": ["orders", "customers"],
                    "theme": saved_theme,
                },
            }
        )
    )

    text_res = runner.invoke(app, ["config"])
    assert text_res.exit_code == 0, text_res.output
    assert SECRET not in text_res.output
    assert "Current store: s3://bucket/profiles.db" in text_res.output
    assert "Baselines locked: yes" in text_res.output
    assert "Tables: orders, customers" in text_res.output
    assert "Dashboard theme:" in text_res.output
    assert "config.json" in text_res.output
    assert "scherlok config --theme" in text_res.output
    assert repr(saved_theme) in text_res.output

    json_res = runner.invoke(app, ["config", "--output", "json"])
    assert json_res.exit_code == 0, json_res.output
    assert json_res.stderr == ""
    assert json_res.output == json_res.stdout
    assert SECRET not in json_res.output
    payload = json.loads(json_res.stdout)
    assert payload == {
        "connection_configured": True,
        "connection_source": "config",
        "store": "s3://bucket/profiles.db",
        "baseline_locked": True,
        "tables": ["orders", "customers"],
        "theme": saved_theme,
    }
    assert type(payload["theme"]) is type(saved_theme)

    repaired = runner.invoke(app, ["config", "--theme", "light"])
    assert repaired.exit_code == 0, repaired.output
    assert _config_json()["theme"] == "light"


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
