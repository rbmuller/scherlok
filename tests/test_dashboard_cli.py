"""Tests for `scherlok dashboard` CLI command."""

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

import scherlok.config as config
from scherlok.cli import app

runner = CliRunner()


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
        ({"theme": "dark"}, [], "dark"),
        ({"theme": "dark"}, ["--theme", "light"], "light"),
        ({"theme": "dark"}, ["--theme", "auto"], "auto"),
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
