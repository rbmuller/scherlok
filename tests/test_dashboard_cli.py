"""Tests for `scherlok dashboard` CLI command."""

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

import scherlok.config as config
from scherlok.cli import app

runner = CliRunner()


@pytest.mark.parametrize("render_fails", [False, True])
def test_dashboard_never_uploads_remote_store(tmp_path, monkeypatch, render_fails):
    monkeypatch.setenv("SCHERLOK_STORE", "s3://bucket/profiles.db")
    with (
        patch("scherlok.store.remote.download") as download,
        patch("scherlok.store.remote.upload") as upload,
        patch("scherlok.dashboard.render_dashboard", return_value="<html></html>",
              side_effect=ValueError("render failed") if render_fails else None),
    ):
        result = runner.invoke(app, ["dashboard", "--out", str(tmp_path / "report.html")])

    assert result.exit_code == (1 if render_fails else 0), result.output
    download.assert_called_once()
    assert download.call_args.args[0] == "s3://bucket/profiles.db"
    upload.assert_not_called()
    assert (tmp_path / "report.html").exists() is not render_fails


def test_dashboard_help():
    result = runner.invoke(app, ["dashboard", "--help"])
    assert result.exit_code == 0
    assert "dashboard" in result.output.lower()
    assert "self-contained HTML" in result.output


def test_dashboard_invalid_theme(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    out = tmp_path / "report.html"
    result = runner.invoke(
        app, ["dashboard", "--out", str(out), "--theme", "neon-pink"]
    )
    assert result.exit_code == 1
    assert "theme must be one of" in result.output


def test_dashboard_writes_file(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    out = tmp_path / "report.html"
    result = runner.invoke(app, ["dashboard", "--out", str(out)])
    assert result.exit_code == 0, result.output
    assert out.is_file()
    html = out.read_text()
    assert "<!DOCTYPE html>" in html
    assert "scherlok" in html
    assert "Dashboard written to" in result.output
    assert '<html lang="en" data-theme="auto">' in html
    assert not config.CONFIG_FILE.exists()


@pytest.mark.parametrize(
    ("settings", "args", "expected"),
    [
        ({"store": None}, [], "auto"),
        ({"theme": None}, [], "auto"),
        ({"theme": "dark"}, [], "dark"),
        ({"theme": "Dark"}, [], "dark"),
        ({"theme": " LIGHT "}, [], "light"),
        ({"theme": "AUTO"}, [], "auto"),
        ({"theme": "dark"}, ["--theme", "light"], "light"),
        ({"theme": "dark"}, ["--theme", "auto"], "auto"),
        ({"theme": "dark"}, ["--theme", "Light"], "light"),
        ({"theme": "pink"}, ["--theme", "light"], "light"),
        ({"theme": 123}, ["--theme", "dark"], "dark"),
    ],
)
def test_dashboard_theme(tmp_path, settings, args, expected):
    config.SCHERLOK_DIR.mkdir()
    saved = json.dumps({"settings": settings})
    config.CONFIG_FILE.write_text(saved)
    out = tmp_path / "report.html"
    result = runner.invoke(app, ["dashboard", "--out", str(out), *args])
    assert result.exit_code == 0, result.output
    assert f'<html lang="en" data-theme="{expected}">' in out.read_text()
    assert config.CONFIG_FILE.read_text() == saved


@pytest.mark.parametrize("bad_theme", ["[bold red]pink[/bold red]", "[/red]pink"])
def test_dashboard_invalid_theme_escapes_rich_markup(tmp_path: Path, bad_theme: str):
    out = tmp_path / "report.html"
    result = runner.invoke(app, ["dashboard", "--out", str(out), "--theme", bad_theme])
    assert result.exit_code == 1
    assert bad_theme in result.output
    assert "theme must be one of" in result.output
    assert not out.exists()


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
    ],
)
def test_dashboard_invalid_saved_theme_errors(tmp_path: Path, saved_theme):
    config.SCHERLOK_DIR.mkdir()
    config.CONFIG_FILE.write_text(json.dumps({"settings": {"theme": saved_theme}}))
    out = tmp_path / "report.html"
    result = runner.invoke(app, ["dashboard", "--out", str(out)])
    assert result.exit_code == 1
    assert "config.json" in result.output
    assert "scherlok config --theme" in result.output
    assert repr(saved_theme) in result.output
    assert not out.exists()
