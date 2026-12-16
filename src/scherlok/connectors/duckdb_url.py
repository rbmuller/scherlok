"""Build and read local DuckDB file URLs without requiring the DuckDB driver."""

import re
from pathlib import PurePath
from urllib.parse import quote, unquote, urlparse

_WINDOWS_DRIVE_PATH = re.compile(r"^[A-Za-z]:[/\\]")


def duckdb_file_url(path: PurePath) -> str:
    """Encode an absolute local database path in Scherlok's DuckDB URL format."""
    # Keep the existing dbt spelling: the URL also names its stored baseline scope.
    return f"duckdb:///{quote(path.as_posix(), safe='/')}"


def duckdb_database_path(connection_string: str) -> str:
    """Extract the path or memory marker from a DuckDB connection string."""
    parsed = urlparse(connection_string)
    if parsed.netloc == ":memory:" or parsed.path == "/:memory:":
        return ":memory:"
    if parsed.scheme == "duckdb" and parsed.netloc:
        # Older demo output put Windows drives in the authority instead of the path.
        drive_path = unquote(parsed.netloc + parsed.path)
        if _WINDOWS_DRIVE_PATH.match(drive_path):
            return drive_path
        raise ValueError(
            f"Invalid duckdb URL: {connection_string!r}. "
            "Use 'duckdb:///path/to/file.db' or 'duckdb:///:memory:'."
        )
    path = unquote(parsed.path)
    drive_path = path.lstrip("/")
    return drive_path if _WINDOWS_DRIVE_PATH.match(drive_path) else path
