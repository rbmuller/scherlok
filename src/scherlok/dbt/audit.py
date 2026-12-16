"""Audit dbt test selection using manifest metadata and dbt's selector engine."""

import json
import subprocess


def selected_tests(project_dir: str, selectors: list[str]) -> set[str]:
    """Resolve each production job separately and union its test IDs."""
    selected = set()
    for selector in selectors:
        cmd = [
            "dbt",
            "--quiet",
            "ls",
            "--project-dir",
            project_dir,
            "--resource-type",
            "test",
            "--select",
            selector,
            "--output",
            "json",
        ]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        except FileNotFoundError as exc:
            raise ValueError(
                "dbt executable not found; install dbt and ensure it is on PATH"
            ) from exc
        if result.returncode:
            raise ValueError(
                f"dbt ls failed with exit code {result.returncode}: {result.stderr.strip()}"
            )
        for line in result.stdout.splitlines():
            if not line.strip():
                continue
            try:
                node = json.loads(line)
                selected.add(node["unique_id"])
            except (ValueError, KeyError, TypeError) as exc:
                raise ValueError(f"Invalid dbt ls JSON output: {line}") from exc
    return selected


def audit_tests(manifest: dict, selected: set[str]) -> dict:
    """Report unselected tests and models without a selected direct test."""
    nodes = manifest.get("nodes", {})
    tests = {key: node for key, node in nodes.items() if node.get("resource_type") == "test"}
    missing = []
    covered = set()
    for key, node in tests.items():
        dependencies = node.get("depends_on", {}).get("nodes", [])
        attached = node.get("attached_node")
        if attached:
            models = [attached] if attached.startswith("model.") else []
        else:
            model_dependencies = [dep for dep in dependencies if dep.startswith("model.")]
            models = model_dependencies if len(model_dependencies) == 1 else []
        if key in selected:
            covered.update(models)
            continue
        config = node.get("config") or {}
        missing.append(
            {
                "unique_id": key,
                "severity": str(config.get("severity", "ERROR")).upper(),
                "tags": sorted(node.get("tags") or []),
                "models": sorted(models),
            }
        )
    missing.sort(key=lambda item: (item["severity"] != "ERROR", item["unique_id"]))
    exposed = set()
    for exposure in manifest.get("exposures", {}).values():
        exposed.update((exposure.get("depends_on") or {}).get("nodes", []))
    pending = list(exposed)
    while pending:
        key = pending.pop()
        for dep in (nodes.get(key, {}).get("depends_on") or {}).get("nodes", []):
            if dep not in exposed:
                exposed.add(dep)
                pending.append(dep)
    uncovered = sorted(
        (
            key
            for key, node in nodes.items()
            if node.get("resource_type") == "model" and key not in covered
        ),
        key=lambda key: (key not in exposed, key),
    )
    return {"unselected_tests": missing, "uncovered_models": uncovered}


def fails_audit(report: dict) -> bool:
    """Return whether an error-severity test is absent from production selectors."""
    return any(test["severity"] == "ERROR" for test in report["unselected_tests"])
