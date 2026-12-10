"""Column distribution profiling — mean, stddev, nulls, cardinality."""

from collections.abc import Sequence

from scherlok.connectors.base import BaseConnector


def profile_distribution(connector: BaseConnector, table: str, column: str) -> dict:
    """Profile the distribution of a single column.

    Only aggregates are copied from the connector's stats, so a value read
    from a row never reaches the profile store, whatever the connector returns.

    Returns:
        Dict with keys: mean, stddev, null_count, null_rate, distinct_count.
    """
    stats = connector.get_column_stats(table, column)
    row_count = connector.get_row_count(table)
    return _distribution_from_stats(stats, row_count)


def profile_distributions(
    connector: BaseConnector, table: str, columns: Sequence[dict], row_count: int
) -> dict[str, dict]:
    """Profile all columns using a connector's table-level aggregate query."""
    if not columns:
        return {}

    stats_by_column = connector.get_table_stats(table, columns)
    return {
        column["name"]: _distribution_from_stats(stats_by_column[column["name"]], row_count)
        for column in columns
    }


def _distribution_from_stats(stats: dict, row_count: int) -> dict:
    null_rate = stats["null_count"] / row_count if row_count > 0 else 0.0

    return {
        "mean": stats.get("mean"),
        "stddev": stats.get("stddev"),
        "null_count": stats["null_count"],
        "null_rate": round(null_rate, 4),
        "distinct_count": stats["distinct_count"],
    }
