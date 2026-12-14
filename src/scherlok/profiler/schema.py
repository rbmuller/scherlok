"""Schema profiling — columns, types, nullability."""

from collections.abc import Sequence

from scherlok.connectors.base import BaseConnector


def profile_schema(
    connector: BaseConnector, table: str, columns: Sequence[dict] | None = None
) -> dict:
    """Profile the schema of a table.

    Returns:
        Dict with key: columns (list of {"name", "type", "nullable"}).
    """
    columns = [
        {key: column[key] for key in ("name", "type", "nullable") if key in column}
        for column in (connector.get_columns(table) if columns is None else columns)
    ]
    return {"columns": columns}
