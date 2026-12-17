"""Parse MotherDuck URLs for connection and scope without importing optional DuckDB."""

import re

MD_PREFIX = "md:"
_MD_URL = re.compile(rf"duckdb:///?{MD_PREFIX}([a-z0-9_-]+)", re.ASCII | re.IGNORECASE)


def motherduck_path(url: str) -> str | None:
    """Return a canonical path with no credentials or attach options."""
    match = _MD_URL.fullmatch(url)
    return MD_PREFIX + match[1] if match else None
