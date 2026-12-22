"""Resolve a Scherlok connection string from a dbt project's profiles.yml.

Supports the adapters Scherlok speaks: postgres, bigquery, snowflake, mysql, duckdb, databricks.
Renders only `{{ env_var('FOO') }}` / `{{ env_var('FOO', 'default') }}` — anything
else (full Jinja, secrets:// resolvers, etc.) raises and asks the user to pass
--connection-string explicitly.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from scherlok.connectors.databricks import (
    CATALOG_PARAM,
    DATABRICKS_SCHEME,
    HTTP_PATH_PARAM,
    SCHEMA_PARAM,
)
from scherlok.connectors.duckdb_url import MAIN_SCHEMA as DUCKDB_DEFAULT_SCHEMA
from scherlok.connectors.duckdb_url import SCHEMA_PATH_MARKER
from scherlok.connectors.postgres import DEFAULT_SCHEMA as POSTGRES_DEFAULT_SCHEMA

ENV_VAR_PATTERN = re.compile(
    r"""\{\{\s*env_var\(\s*['"]([^'"]+)['"](?:\s*,\s*['"]([^'"]*)['"])?\s*\)\s*\}\}"""
)


DUCKDB_MEMORY = ":memory:"


class ProfileResolutionError(ValueError):
    """Raised when profiles.yml cannot be resolved into a connection string."""


def resolve_connection_string(
    project_dir: str | Path,
    profiles_dir: str | Path | None = None,
    target: str | None = None,
) -> str:
    """Resolve the connection string for a dbt project.

    Reads dbt_project.yml to find the profile name, then looks it up in
    profiles.yml under the chosen target.

    Args:
        project_dir: Path to the dbt project root (must contain dbt_project.yml).
        profiles_dir: Where profiles.yml lives. Defaults to ~/.dbt.
        target: Override the default target from profiles.yml.

    Raises:
        ProfileResolutionError: When required files/keys are missing or the
            adapter is unsupported.
    """
    try:
        import yaml  # type: ignore[import-untyped]
    except ImportError as exc:
        raise ProfileResolutionError(
            "PyYAML not installed. Install with `pip install scherlok[dbt]` "
            "or pass --connection-string explicitly."
        ) from exc

    project_path = Path(project_dir)
    project_yml_path = project_path / "dbt_project.yml"
    if not project_yml_path.is_file():
        raise ProfileResolutionError(
            f"dbt_project.yml not found at {project_yml_path}."
        )

    with project_yml_path.open("r", encoding="utf-8") as f:
        project_yml = yaml.safe_load(f) or {}

    profile_name = project_yml.get("profile")
    if not profile_name:
        raise ProfileResolutionError(
            f"`profile:` key missing from {project_yml_path}."
        )

    profiles_path = _resolve_profiles_path(profiles_dir)
    if not profiles_path.is_file():
        raise ProfileResolutionError(
            f"profiles.yml not found at {profiles_path}. "
            f"Set DBT_PROFILES_DIR or pass --profiles-dir."
        )

    with profiles_path.open("r", encoding="utf-8") as f:
        profiles_yml = yaml.safe_load(f) or {}

    profile = profiles_yml.get(profile_name)
    if not profile:
        raise ProfileResolutionError(
            f"Profile '{profile_name}' not found in {profiles_path}."
        )

    chosen_target = target or profile.get("target")
    if not chosen_target:
        raise ProfileResolutionError(
            f"No target specified and profile '{profile_name}' has no default target."
        )

    outputs = profile.get("outputs", {})
    output = outputs.get(chosen_target)
    if not output:
        raise ProfileResolutionError(
            f"Target '{chosen_target}' not found under profile '{profile_name}'."
        )

    rendered = _render_env_vars(output)
    return _output_to_connection_string(rendered, project_path)


def _resolve_profiles_path(profiles_dir: str | Path | None) -> Path:
    """Return the absolute path to profiles.yml."""
    if profiles_dir:
        return Path(profiles_dir) / "profiles.yml"
    env_dir = os.environ.get("DBT_PROFILES_DIR")
    if env_dir:
        return Path(env_dir) / "profiles.yml"
    return Path.home() / ".dbt" / "profiles.yml"


def _render_env_vars(value: Any) -> Any:
    """Recursively render `{{ env_var('NAME', 'default') }}` in strings."""
    if isinstance(value, str):
        return ENV_VAR_PATTERN.sub(_replace_env_var, value)
    if isinstance(value, dict):
        return {k: _render_env_vars(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_render_env_vars(v) for v in value]
    return value


def _replace_env_var(match: re.Match) -> str:
    name = match.group(1)
    default = match.group(2) or ""
    return os.environ.get(name, default)


def _output_to_connection_string(output: dict, project_dir: Path) -> str:
    """Map a rendered dbt output block to a Scherlok connection string."""
    adapter_type = output.get("type", "")

    if adapter_type == "postgres":
        return _postgres_connection_string(output)
    if adapter_type == "bigquery":
        return _bigquery_connection_string(output)
    if adapter_type == "databricks":
        return _databricks_connection_string(output)
    if adapter_type == "snowflake":
        return _snowflake_connection_string(output)
    if adapter_type == "mysql":
        return _mysql_connection_string(output)
    if adapter_type == "duckdb":
        return _duckdb_connection_string(output, project_dir)

    raise ProfileResolutionError(
        f"Unsupported dbt adapter '{adapter_type}'. "
        f"Supported: postgres, bigquery, snowflake, mysql, duckdb, databricks. "
        f"Use --connection-string to bypass profiles.yml."
    )


def _postgres_connection_string(output: dict) -> str:
    user = output.get("user", "")
    password = output.get("password", "")
    host = output.get("host", "localhost")
    port = output.get("port", 5432)
    dbname = output.get("dbname") or output.get("database", "")
    if not user or not dbname:
        raise ProfileResolutionError(
            "Postgres profile missing required fields: user, dbname."
        )
    auth = f"{user}:{password}@" if password else f"{user}@"
    url = f"postgresql://{auth}{host}:{port}/{dbname}"
    # The target's schema, so the models dbt builds there are the tables Scherlok
    # lists (#68). Left out for public, the default, so a connection saved before
    # schemas were read keeps its scope and its baselines.
    schema = output.get("schema") or ""
    if schema and schema != POSTGRES_DEFAULT_SCHEMA:
        url = f"{url}/{quote(schema, safe='')}"
    return url


def _bigquery_connection_string(output: dict) -> str:
    project = output.get("project") or output.get("database", "")
    dataset = output.get("dataset") or output.get("schema", "")
    if not project or not dataset:
        raise ProfileResolutionError(
            "BigQuery profile missing required fields: project, dataset."
        )
    return f"bigquery://{project}/{dataset}"


def _snowflake_connection_string(output: dict) -> str:
    account = output.get("account", "")
    database = output.get("database", "")
    schema = output.get("schema", "")
    if not account or not database or not schema:
        raise ProfileResolutionError(
            "Snowflake profile missing required fields: account, database, schema."
        )
    return f"snowflake://{account}/{database}/{schema}"


def _mysql_connection_string(output: dict) -> str:
    user = output.get("user") or output.get("username", "")
    password = output.get("password", "")
    host = output.get("host") or output.get("server", "localhost")
    port = output.get("port", 3306)
    database = output.get("database") or output.get("schema", "")
    if not user or not database:
        raise ProfileResolutionError(
            "MySQL profile missing required fields: user, database."
        )
    auth = f"{user}:{password}@" if password else f"{user}@"
    return f"mysql://{auth}{host}:{port}/{database}"


def _duckdb_connection_string(output: dict, project_dir: Path) -> str:
    """dbt-duckdb's ``path``, relative to the project like dbt run from there."""
    path = output.get("path") or ""
    if not path or path == DUCKDB_MEMORY:
        raise ProfileResolutionError(
            "DuckDB profile needs a database file in `path`; an in-memory database "
            "is gone once dbt exits."
        )
    database = Path(path)
    if not database.is_absolute():
        database = (project_dir / database).resolve()
    # Percent-encoded, since the connector reads the path back from a URL: a
    # `#` or `?` in a folder name would end it early.
    url = f"duckdb:///{quote(database.as_posix(), safe='/')}"
    schema = output.get("schema") or ""
    if schema and schema != DUCKDB_DEFAULT_SCHEMA:
        url += f"{SCHEMA_PATH_MARKER}{quote(schema, safe='')}"
    return url


def _databricks_connection_string(output: dict) -> str:
    """Resolve a dbt-databricks SQL warehouse target without embedding credentials."""
    host = output.get("host") or output.get("server_hostname")
    path = output.get(HTTP_PATH_PARAM)
    catalog = output.get(CATALOG_PARAM)
    schema = output.get(SCHEMA_PARAM)
    if not all((host, path, catalog, schema)):
        raise ProfileResolutionError(
            "Databricks profile needs host, http_path, catalog and schema; "
            "use DATABRICKS_TOKEN for auth."
        )
    query = urlencode({HTTP_PATH_PARAM: path, CATALOG_PARAM: catalog, SCHEMA_PARAM: schema})
    return f"{DATABRICKS_SCHEME}://{host}?{query}"
