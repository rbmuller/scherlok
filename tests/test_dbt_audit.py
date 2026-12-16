"""Tests for dbt audit selection and CLI behavior."""

import json
import subprocess

from typer.testing import CliRunner

from scherlok.cli import app
from scherlok.dbt.audit import audit_tests, fails_audit, selected_tests


def manifest():
    return {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {
            "model.p.a": {"resource_type": "model"},
            "model.p.b": {"resource_type": "model"},
            "test.p.a": {
                "resource_type": "test",
                "config": {"severity": "warn"},
                "tags": ["standard"],
                "depends_on": {"nodes": ["model.p.a"]},
            },
            "test.p.b": {
                "resource_type": "test",
                "config": {"severity": "error"},
                "tags": ["critical"],
                "depends_on": {"nodes": ["model.p.b"]},
            },
        },
        "exposures": {"exposure.p.b": {"depends_on": {"nodes": ["model.p.b"]}}},
    }


def test_audit_reports_missing_and_prioritizes_exposures():
    report = audit_tests(manifest(), {"test.p.a"})
    assert report["unselected_tests"] == [
        {
            "unique_id": "test.p.b",
            "severity": "ERROR",
            "tags": ["critical"],
            "models": ["model.p.b"],
        }
    ]
    assert report["uncovered_models"] == ["model.p.b"]
    assert fails_audit(report)
    assert not fails_audit(audit_tests(manifest(), {"test.p.b"}))


def test_selectors_are_independent_union(monkeypatch):
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        key = "test.p.a" if "tag:standard" in cmd else "test.p.b"
        return subprocess.CompletedProcess(cmd, 0, json.dumps({"unique_id": key}), "")

    monkeypatch.setattr(subprocess, "run", run)
    assert selected_tests(".", ["tag:standard", "path:models/marts"]) == {"test.p.a", "test.p.b"}
    assert len(calls) == 2
    assert all("--resource-type" in cmd and "test" in cmd for cmd in calls)


def test_cli_failure_preserves_json_and_exit_code(tmp_path, monkeypatch):

    target = tmp_path / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(manifest()), encoding="utf-8")

    def run(*args, **kwargs):
        return subprocess.CompletedProcess(args, 7, "", "bad selector")

    monkeypatch.setattr(subprocess, "run", run)
    result = CliRunner().invoke(
        app, ["dbt-audit", "--project-dir", str(tmp_path), "--select", "tag:x", "--output", "json"]
    )
    assert result.exit_code == 1
    assert "exit code 7" in json.loads(result.stdout)["error"]


def test_missing_dbt_is_actionable(monkeypatch):
    import pytest

    def run(*args, **kwargs):
        raise FileNotFoundError()

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ValueError, match="dbt executable not found"):
        selected_tests(".", ["tag:x"])


def test_cli_gate_and_json(tmp_path, monkeypatch):
    target = tmp_path / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(manifest()), encoding="utf-8")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **k: subprocess.CompletedProcess(a, 0, '{"unique_id":"test.p.a"}', ""),
    )
    result = CliRunner().invoke(
        app,
        [
            "dbt-audit",
            "--project-dir",
            str(tmp_path),
            "--select",
            "tag:standard",
            "--output",
            "json",
            "--fail-on",
        ],
    )
    assert result.exit_code == 1
    assert json.loads(result.stdout)["unselected_tests"][0]["severity"] == "ERROR"


def test_relationship_only_covers_its_attached_model():
    data = manifest()
    data["nodes"]["test.p.relationship"] = {
        "resource_type": "test",
        "attached_node": "model.p.b",
        "depends_on": {"nodes": ["model.p.a", "model.p.b"]},
    }
    report = audit_tests(data, {"test.p.relationship"})
    assert report["uncovered_models"] == ["model.p.a"]
    missing = audit_tests(data, set())["unselected_tests"]
    assert next(t for t in missing if t["unique_id"] == "test.p.relationship")["models"] == [
        "model.p.b"
    ]
