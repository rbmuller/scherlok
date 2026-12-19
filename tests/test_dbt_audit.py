"""Tests for dbt audit selection and CLI behavior."""

import json
import subprocess

from typer.testing import CliRunner

from scherlok.cli import app
from scherlok.dbt.audit import audit_tests, fails_audit, selected_tests


def manifest():
    return {
        "metadata": {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
            "project_name": "p",
        },
        "nodes": {
            "model.p.a": {"resource_type": "model", "package_name": "p"},
            "model.p.b": {"resource_type": "model", "package_name": "p"},
            "test.p.a": {
                "resource_type": "test",
                "package_name": "p",
                "config": {"severity": "warn"},
                "tags": ["standard"],
                "depends_on": {"nodes": ["model.p.a"]},
            },
            "test.p.b": {
                "resource_type": "test",
                "package_name": "p",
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
    assert selected_tests(".", ["tag:standard", "path:models/marts"], "profiles", "prod") == {
        "test.p.a", "test.p.b"
    }
    assert len(calls) == 2
    assert all("--resource-type" in cmd and "test" in cmd for cmd in calls)
    assert all(cmd[cmd.index("--profiles-dir") + 1] == "profiles" for cmd in calls)
    assert all(cmd[cmd.index("--target") + 1] == "prod" for cmd in calls)


def test_packages_are_excluded_by_default():
    data = manifest()
    data["nodes"]["model.pkg.a"] = {"resource_type": "model", "package_name": "pkg"}
    data["nodes"]["test.pkg.a"] = {
        "resource_type": "test",
        "package_name": "pkg",
        "config": {"severity": "error"},
        "depends_on": {"nodes": ["model.pkg.a"]},
    }
    report = audit_tests(data, {"test.p.a", "test.p.b"})
    assert report == {"unselected_tests": [], "uncovered_models": []}
    report = audit_tests(data, {"test.p.a", "test.p.b"}, include_packages=True)
    assert [test["unique_id"] for test in report["unselected_tests"]] == ["test.pkg.a"]
    assert report["uncovered_models"] == ["model.pkg.a"]


def test_gate_thresholds():
    report = audit_tests(manifest(), {"test.p.b"})
    assert not fails_audit(report, "error")
    assert fails_audit(report, "warn")


def test_cli_case_insensitive_output_and_gate(tmp_path, monkeypatch):
    target = tmp_path / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(manifest()), encoding="utf-8")
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, '{"unique_id":"test.p.b"}', "")

    monkeypatch.setattr(subprocess, "run", run)
    args = [
        "dbt-audit", "--project-dir", str(tmp_path), "--select", "tag:critical",
        "--profiles-dir", "profiles", "--target", "prod", "--output", "JSON",
    ]
    runner = CliRunner()
    result = runner.invoke(app, args)
    assert result.exit_code == 0
    assert json.loads(result.stdout)["unselected_tests"][0]["severity"] == "WARN"
    assert calls[0][calls[0].index("--profiles-dir") + 1] == "profiles"
    assert calls[0][calls[0].index("--target") + 1] == "prod"
    assert runner.invoke(app, [*args, "--fail-on", "error"]).exit_code == 0
    assert runner.invoke(app, [*args, "--fail-on", "warn"]).exit_code == 1
    invalid = runner.invoke(app, [*args, "--fail-on", "warning"])
    assert invalid.exit_code == 1
    assert invalid.stdout == ""
    assert "Invalid --fail-on" in invalid.stderr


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
    assert result.stdout == ""
    assert "exit code 7" in result.stderr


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
            "error",
        ],
    )
    assert result.exit_code == 1
    assert json.loads(result.stdout)["unselected_tests"][0]["severity"] == "ERROR"


def test_cli_text_shows_empty_sections(tmp_path, monkeypatch):
    target = tmp_path / "target"
    target.mkdir()
    (target / "manifest.json").write_text(json.dumps(manifest()), encoding="utf-8")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **k: subprocess.CompletedProcess(
            a, 0, '{"unique_id":"test.p.a"}\n{"unique_id":"test.p.b"}', ""
        ),
    )
    result = CliRunner().invoke(
        app, ["dbt-audit", "--project-dir", str(tmp_path), "--select", "tag:standard"]
    )
    assert result.exit_code == 0
    assert result.stdout.count("  none") == 2


def test_relationship_only_covers_its_attached_model():
    data = manifest()
    data["nodes"]["test.p.relationship"] = {
        "resource_type": "test",
        "package_name": "p",
        "attached_node": "model.p.b",
        "depends_on": {"nodes": ["model.p.a", "model.p.b"]},
    }
    report = audit_tests(data, {"test.p.relationship"})
    assert report["uncovered_models"] == ["model.p.a"]
    missing = audit_tests(data, set())["unselected_tests"]
    assert next(t for t in missing if t["unique_id"] == "test.p.relationship")["models"] == [
        "model.p.b"
    ]
