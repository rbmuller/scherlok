"""BigQuery connector using google-cloud-bigquery."""

import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from scherlok.connectors.base import (
    PARAMETER_NAME,
    STAT_DISTINCT_COUNT,
    STAT_DISTINCT_COUNT_ALIAS,
    STAT_INVALID_NUMERIC_COUNT,
    STAT_INVALID_NUMERIC_COUNT_ALIAS,
    STAT_MEAN,
    STAT_MEAN_ALIAS,
    STAT_NULL_COUNT,
    STAT_NULL_COUNT_ALIAS,
    STAT_STDDEV,
    STAT_STDDEV_ALIAS,
    TABLE_NAME_SEPARATOR,
    TABLE_STATS_CHUNK_SIZE,
    BaseConnector,
    IncrementStats,
    RelationNamespace,
)

_BACKSLASH = "\\"
_BACKTICK = "`"
_SINGLE_QUOTE = "'"

# Metadata of the connection's dataset, read by `get_columns` and `get_last_modified`.
_COLUMNS_VIEW = "INFORMATION_SCHEMA.COLUMNS"
_COLUMN_NAME_FIELD = "column_name"
_TABLES_METADATA = "__TABLES__"
NUMERIC_DATA_TYPES = {"INT64", "FLOAT64", "NUMERIC", "BIGNUMERIC"}
NON_GROUPABLE_DISTINCT_TYPES = {"GEOGRAPHY", "JSON"}
_NON_GROUPABLE_NESTED_TYPE = re.compile(r"(?:\bARRAY\s*<|\bJSON(?=\s*[,>])|\bGEOGRAPHY(?=\s*[,>]))")
_INVALID_GROUPING_TYPE = re.compile(
    r"(?:grouping by expressions of type .+ is not allowed|"
    r"\b(?:not groupable|must be groupable)\b|"
    r"\binvalid cast from .+ to .+|"
    r"\b(?:cannot|can't) cast .+ to .+|"
    r"\btype\b.+\b(?:cannot|can't|is not allowed|is not supported)\b"
    r".+\b(?:distinct|group|grouping)\b|"
    r"\bdistinct\b.+\b(?:not allowed|not supported|cannot|can't)\b.+\btype\b)",
    re.IGNORECASE,
)
_NUMERIC_AVG_OVERFLOW = re.compile(
    r"(?:\bError in AVG aggregation:\s*(?:numeric|floating[- ]point) overflow\b|"
    r"\b(?:numeric|floating[- ]point) overflow (?:in|during) AVG\b)",
    re.IGNORECASE,
)


def _normalized_data_type(data_type: Any) -> str:
    """Return the base type without BigQuery's optional precision parameters."""
    return str(data_type or "").split("(", 1)[0].strip().upper()


def _has_non_groupable_distinct_type(data_type: str) -> bool:
    """Whether a type cannot safely appear in ``COUNT(DISTINCT ...)``."""
    normalized = data_type.strip().upper()
    return normalized in NON_GROUPABLE_DISTINCT_TYPES or bool(
        _NON_GROUPABLE_NESTED_TYPE.search(normalized)
    )


def _bigquery_bad_request_errors(error: Exception) -> list[Mapping[str, Any]]:
    """Return BigQuery ErrorProto entries from an API-core BadRequest."""
    try:
        from google.api_core.exceptions import BadRequest
    except ImportError:
        return []
    if not isinstance(error, BadRequest):
        return []

    errors = getattr(error, "errors", ())
    if not errors or any(not isinstance(detail, Mapping) for detail in errors):
        return []
    return list(errors)


def _is_unsupported_type_bad_request(error: Exception) -> bool:
    """Whether BigQuery rejected an operation because a type is unsupported."""
    errors = _bigquery_bad_request_errors(error)
    return bool(errors) and all(
        detail.get("reason") == "invalidQuery"
        and _INVALID_GROUPING_TYPE.search(str(detail.get("message", "")))
        for detail in errors
    )


def _is_profile_overflow_bad_request(error: Exception) -> bool:
    """Whether AVG failed with a BigQuery numeric or floating-point overflow."""
    errors = _bigquery_bad_request_errors(error)
    return bool(errors) and all(
        detail.get("reason") == "invalidQuery"
        and _NUMERIC_AVG_OVERFLOW.search(str(detail.get("message", "")))
        for detail in errors
    )


def _is_profile_local_bad_request(error: Exception) -> bool:
    """Whether a BadRequest is safe to isolate to one column profile."""
    return _is_unsupported_type_bad_request(error) or _is_profile_overflow_bad_request(error)


def _escape(text: str, quote: str) -> str:
    """Escape ``quote`` and every backslash in ``text`` with a backslash.

    BigQuery reads the same escape sequences inside backticks (identifiers)
    and single quotes (strings), so a backslash is escaped first: otherwise
    a trailing backslash would escape the closing quote.
    """
    return text.replace(_BACKSLASH, _BACKSLASH * 2).replace(quote, _BACKSLASH + quote)


class BigQueryConnector(BaseConnector):
    """Connector for Google BigQuery.

    Connection string format:
        bigquery://project-id/dataset-name

    Requires google-cloud-bigquery:
        pip install scherlok[bigquery]

    Authentication via Application Default Credentials (ADC):
        gcloud auth application-default login
    """

    def __init__(self, connection_string: str) -> None:
        super().__init__(connection_string)
        self._client: Any = None
        self._project: str = ""
        self._dataset: str = ""
        self._parse_connection_string()

    def _parse_connection_string(self) -> None:
        """Parse bigquery://project-id/dataset-name into components."""
        path = self.connection_string.replace("bigquery://", "")
        parts = path.strip("/").split("/")
        if len(parts) < 2:
            raise ValueError(
                "BigQuery connection string must be: bigquery://project-id/dataset-name"
            )
        self._project = parts[0]
        self._dataset = parts[1]

    def connect(self) -> bool:
        """Validate connection to BigQuery."""
        try:
            from google.cloud import bigquery
        except ImportError:
            self._last_error = (
                "google-cloud-bigquery not installed\n  Hint: pip install scherlok[bigquery]"
            )
            return False

        try:
            self._client = bigquery.Client(project=self._project)
            # Validate by listing tables (lightweight call)
            dataset_ref = self._client.dataset(self._dataset)
            list(self._client.list_tables(dataset_ref, max_results=1))
            return True
        except Exception as exc:
            self._last_error = self._classify_error(str(exc))
            return False

    @staticmethod
    def _classify_error(message: str) -> str:
        """Map google-cloud-bigquery error text to a short, actionable hint."""
        msg = message.strip()
        lowered = msg.lower()
        if (
            "default credentials" in lowered
            or "could not automatically determine credentials" in lowered
        ):
            return (
                "Application Default Credentials not found\n"
                "  Hint: gcloud auth application-default login"
            )
        if "permission denied" in lowered or "forbidden" in lowered or "403" in lowered:
            return (
                "permission denied — the authenticated identity lacks access to this dataset\n"
                "  Hint: grant `roles/bigquery.dataViewer` and `roles/bigquery.jobUser`"
            )
        if "not found" in lowered and "dataset" in lowered:
            return (
                "dataset not found — check the dataset name and project\n"
                "  Hint: bigquery://<project>/<dataset>"
            )
        if "not found" in lowered and "project" in lowered:
            return "project not found — check the project ID in your connection string"
        if "billing" in lowered:
            return (
                "billing not enabled on the project\n"
                "  Hint: enable billing in the GCP console for this project"
            )
        first_line = msg.splitlines()[0] if msg else "unknown error"
        return first_line

    def _query(
        self,
        sql: str,
        query_parameters: Sequence[tuple[str, str, Any]] | None = None,
    ) -> list[dict]:
        """Execute a query and return results as list of dicts."""
        if query_parameters is None:
            job = self._client.query(sql)
        else:
            from google.cloud import bigquery

            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter(name, data_type, value)
                    for name, data_type, value in query_parameters
                ]
            )
            job = self._client.query(sql, job_config=job_config)
        result = job.result()
        return [dict(row) for row in result]

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Quote a BigQuery identifier in backticks.

        Inside backticks BigQuery reads the escape sequences of a string
        literal, so a backslash and a backtick are escaped with a backslash.
        """
        return f"{_BACKTICK}{_escape(identifier, _BACKTICK)}{_BACKTICK}"

    @staticmethod
    def _quote_string(value: str) -> str:
        """Return ``value`` as a single-quoted BigQuery string literal."""
        return f"{_SINGLE_QUOTE}{_escape(value, _SINGLE_QUOTE)}{_SINGLE_QUOTE}"

    def _dataset_metadata(self, view: str) -> str:
        """The metadata ``view`` (`_COLUMNS_VIEW`, `_TABLES_METADATA`) of the dataset."""
        dataset = self._quote_name_parts((self._project, self._dataset))
        return f"{dataset}{TABLE_NAME_SEPARATOR}{view}"

    def _quote_listed_table(self, table: str) -> str:
        """A listed table, in the connection's dataset."""
        return self._quote_dataset_table(table)

    def _quote_dataset_table(self, table: str) -> str:
        """``table``, one name as `list_tables` returns it, in the connection's dataset."""
        return self._quote_name_parts((self._project, self._dataset, table))

    def _table_name_parts(self, table: str) -> list[str]:
        """``table`` in the connection's dataset, ``dataset.table`` or ``project.dataset.table``."""
        parts = super()._table_name_parts(table)
        defaults = [self._project, self._dataset][: self.MAX_TABLE_NAME_PARTS - len(parts)]
        return [*defaults, *parts]

    def _fetch_one(
        self, sql: str, parameters: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Run ``sql`` and return its single row keyed by column alias.

        ``parameters`` are bound by position to the names `_parameter_placeholder`
        gives them, each with the BigQuery type of its Python value.
        """
        if parameters is None:
            return self._query(sql)[0]
        query_parameters = [
            (PARAMETER_NAME.format(index), _bigquery_parameter_type(value), value)
            for index, value in enumerate(parameters)
        ]
        return self._query(sql, query_parameters)[0]

    def namespace(self) -> RelationNamespace:
        """The project and dataset of the connection string."""
        return RelationNamespace(database=self._project, schema=self._dataset)

    def list_tables(self) -> list[str]:
        """List all tables in the dataset."""
        dataset_ref = self._client.dataset(self._dataset)
        tables = self._client.list_tables(dataset_ref)
        return sorted(t.table_id for t in tables)

    def get_row_count(self, table: str) -> int:
        """Return row count for a table."""
        fqn = self._quote_dataset_table(table)
        rows = self._query(f"SELECT COUNT(*) AS cnt FROM {fqn}")
        return rows[0]["cnt"] if rows else 0

    def get_columns(self, table: str) -> list[dict]:
        """Return column metadata from INFORMATION_SCHEMA."""
        sql = (
            f"SELECT column_name, data_type, is_nullable "
            f"FROM {self._dataset_metadata(_COLUMNS_VIEW)} "
            f"WHERE table_name = {self._quote_string(table)} "
            f"ORDER BY ordinal_position"
        )
        rows = self._query(sql)
        return [
            {
                "name": r["column_name"],
                "type": r["data_type"],
                "nullable": r["is_nullable"] == "YES",
            }
            for r in rows
        ]

    def get_column_stats(self, table: str, column: str) -> dict:
        """Calculate statistics for a column."""
        data_type = next(
            (
                str(item.get("type", ""))
                for item in self.get_columns(table)
                if item["name"] == column
            ),
            "",
        )
        return self._get_column_stats(table, column, data_type=data_type)

    def _get_column_stats(self, table: str, column: str, data_type: str | None) -> dict:
        """Calculate column stats, using schema type when called from a batch fallback."""
        fqn = self._quote_dataset_table(table)
        col = self._quote_identifier(column)
        stats: dict[str, Any] = {}

        # Null and distinct counts
        sql = (
            f"SELECT "
            f"  COUNTIF({col} IS NULL) AS {STAT_NULL_COUNT}, "
            f"  COUNT(DISTINCT {col}) AS {STAT_DISTINCT_COUNT} "
            f"FROM {fqn}"
        )
        try:
            rows = self._query(sql)
        except Exception as error:
            if not _is_unsupported_type_bad_request(error):
                raise
            # BigQuery cannot count distinct values for some types such as JSON.
            # Keep the supported null count and report unknown cardinality.
            null_sql = (
                f"SELECT COUNTIF({col} IS NULL) AS {STAT_NULL_COUNT}, "
                f"COUNT(*) AS row_count FROM {fqn}"
            )
            null_rows = self._query(null_sql)
            if null_rows:
                stats[STAT_NULL_COUNT] = null_count = null_rows[0][STAT_NULL_COUNT]
                row_count = null_rows[0]["row_count"]
            else:
                stats[STAT_NULL_COUNT] = null_count = row_count = 0
            if null_count == row_count:
                stats[STAT_DISTINCT_COUNT] = 0
            else:
                distinct_sql = f"SELECT COUNT(DISTINCT {col}) AS {STAT_DISTINCT_COUNT} FROM {fqn}"
                try:
                    distinct_rows = self._query(distinct_sql)
                    distinct_count = distinct_rows[0][STAT_DISTINCT_COUNT] if distinct_rows else 0
                    non_null_rows = row_count - null_count
                    stats[STAT_DISTINCT_COUNT] = (
                        distinct_count
                        if distinct_count <= non_null_rows
                        and (distinct_count > 0 or non_null_rows == 0)
                        else None
                    )
                except Exception as error:
                    if not _is_unsupported_type_bad_request(error):
                        raise
                    stats[STAT_DISTINCT_COUNT] = None
        else:
            if rows:
                stats[STAT_NULL_COUNT] = rows[0][STAT_NULL_COUNT]
                stats[STAT_DISTINCT_COUNT] = rows[0][STAT_DISTINCT_COUNT]
            else:
                stats[STAT_NULL_COUNT] = 0
                stats[STAT_DISTINCT_COUNT] = 0

        base_type = _normalized_data_type(data_type) if data_type is not None else None
        if data_type is not None and base_type not in NUMERIC_DATA_TYPES | {"STRING"}:
            stats[STAT_MEAN] = stats[STAT_STDDEV] = None
            return stats

        # A known STRING schema preserves numeric-text behavior with safe casts.
        if base_type == "STRING":
            moments = (
                f"AVG(SAFE_CAST({col} AS FLOAT64)) AS {STAT_MEAN}, "
                f"STDDEV(SAFE_CAST({col} AS FLOAT64)) AS {STAT_STDDEV}, "
                f"COUNTIF({col} IS NOT NULL AND SAFE_CAST({col} AS FLOAT64) IS NULL) "
                f"AS {STAT_INVALID_NUMERIC_COUNT}"
            )
        else:
            moments = (
                f"AVG(CAST({col} AS FLOAT64)) AS {STAT_MEAN}, "
                f"STDDEV(CAST({col} AS FLOAT64)) AS {STAT_STDDEV}"
            )
        try:
            sql = f"SELECT {moments} FROM {fqn}"
            rows = self._query(sql)
            if rows:
                invalid_numeric_values = (
                    rows[0].get(STAT_INVALID_NUMERIC_COUNT, 0) if base_type == "STRING" else 0
                )
                if invalid_numeric_values:
                    stats[STAT_MEAN] = stats[STAT_STDDEV] = None
                else:
                    stats[STAT_MEAN] = rows[0][STAT_MEAN]
                    stats[STAT_STDDEV] = rows[0][STAT_STDDEV]
            else:
                stats[STAT_MEAN] = stats[STAT_STDDEV] = None
        except Exception as error:
            if not _is_profile_local_bad_request(error):
                raise
            stats[STAT_MEAN] = stats[STAT_STDDEV] = None

        return stats

    def get_table_stats(
        self,
        table: str,
        columns: Sequence[dict],
        *,
        freshness_column: str | None = None,
        after: date | datetime | str | None = None,
        until: datetime | None = None,
    ) -> dict[str, dict] | IncrementStats:
        """Calculate statistics in one billed query per chunk of columns."""
        if freshness_column is not None or after is not None or until is not None:
            return BaseConnector.get_table_stats(
                self,
                table,
                columns,
                freshness_column=freshness_column,
                after=after,
                until=until,
            )
        result: dict[str, dict] = {}
        fqn = self._quote_dataset_table(table)

        for start in range(0, len(columns), TABLE_STATS_CHUNK_SIZE):
            chunk = columns[start : start + TABLE_STATS_CHUNK_SIZE]
            aggregates: list[str] = []
            aliases: list[tuple[str, str, str | None, str | None, str | None, str | None]] = []
            has_non_groupable_type = False

            for index, column in enumerate(chunk):
                name = column["name"]
                quoted_column = self._quote_identifier(name)
                null_alias = STAT_NULL_COUNT_ALIAS.format(index)
                data_type = str(column.get("type", "")).strip().upper()
                base_type = _normalized_data_type(data_type)
                distinct_alias = (
                    None
                    if _has_non_groupable_distinct_type(data_type)
                    else STAT_DISTINCT_COUNT_ALIAS.format(index)
                )
                aggregates.append(f"COUNTIF({quoted_column} IS NULL) AS {null_alias}")
                if distinct_alias is None:
                    has_non_groupable_type = True
                else:
                    aggregates.append(f"COUNT(DISTINCT {quoted_column}) AS {distinct_alias}")
                mean_alias = stddev_alias = None
                invalid_numeric_alias = None
                if base_type in NUMERIC_DATA_TYPES:
                    mean_alias = STAT_MEAN_ALIAS.format(index)
                    stddev_alias = STAT_STDDEV_ALIAS.format(index)
                    aggregates.extend(
                        [
                            f"AVG(CAST({quoted_column} AS FLOAT64)) AS {mean_alias}",
                            f"STDDEV(CAST({quoted_column} AS FLOAT64)) AS {stddev_alias}",
                        ]
                    )
                elif base_type == "STRING":
                    # Preserve the old CAST query's all-or-nothing moments for strings.
                    mean_alias = STAT_MEAN_ALIAS.format(index)
                    stddev_alias = STAT_STDDEV_ALIAS.format(index)
                    invalid_numeric_alias = STAT_INVALID_NUMERIC_COUNT_ALIAS.format(index)
                    aggregates.extend(
                        [
                            f"AVG(SAFE_CAST({quoted_column} AS FLOAT64)) AS {mean_alias}",
                            f"STDDEV(SAFE_CAST({quoted_column} AS FLOAT64)) AS {stddev_alias}",
                            f"COUNTIF({quoted_column} IS NOT NULL AND "
                            f"SAFE_CAST({quoted_column} AS FLOAT64) IS NULL) AS "
                            f"{invalid_numeric_alias}",
                        ]
                    )
                aliases.append(
                    (
                        name,
                        null_alias,
                        distinct_alias,
                        mean_alias,
                        stddev_alias,
                        invalid_numeric_alias,
                    )
                )

            row_count_alias = "row_count" if has_non_groupable_type else None
            if row_count_alias:
                aggregates.append(f"COUNT(*) AS {row_count_alias}")

            try:
                rows = self._query(f"SELECT {', '.join(aggregates)} FROM {fqn}")
            except Exception as error:
                if not _is_profile_local_bad_request(error):
                    raise
                # One failed aggregate must not discard counts or profiles for
                # neighboring columns. The single-column path preserves counts
                # when its numeric moments cannot be calculated.
                for column in chunk:
                    name = column["name"]
                    result[name] = self._get_column_stats(table, name, str(column.get("type", "")))
                continue
            row = rows[0] if rows else {}
            for (
                name,
                null_alias,
                distinct_alias,
                mean_alias,
                stddev_alias,
                invalid_numeric_alias,
            ) in aliases:
                has_invalid_numeric_values = (
                    bool(row.get(invalid_numeric_alias)) if invalid_numeric_alias else False
                )
                if has_invalid_numeric_values:
                    mean = stddev = None
                else:
                    mean = row.get(mean_alias) if mean_alias else None
                    stddev = row.get(stddev_alias) if stddev_alias else None
                null_count = int(row.get(null_alias) or 0)
                if distinct_alias:
                    distinct_count = int(row.get(distinct_alias) or 0)
                elif row_count_alias and int(row.get(row_count_alias) or 0) == null_count:
                    distinct_count = 0
                else:
                    distinct_count = None
                result[name] = {
                    STAT_NULL_COUNT: null_count,
                    STAT_DISTINCT_COUNT: distinct_count,
                    STAT_MEAN: float(mean) if mean is not None else None,
                    STAT_STDDEV: float(stddev) if stddev is not None else None,
                }

        return result

    def _parameter_placeholder(self, index: int = 0) -> str:
        return f"@{PARAMETER_NAME.format(index)}"

    def _column_lookup(self, table: str, column: str) -> tuple[str, str, str, str]:
        """The columns view of the table's own dataset."""
        project, dataset, name = self._table_name_parts(table)
        view = f"{self._quote_name_parts((project, dataset))}{TABLE_NAME_SEPARATOR}{_COLUMNS_VIEW}"
        return view, dataset, name, column

    def _catalog_match(self, field: str, placeholder: str) -> str:
        """Column names resolve without regard to case in BigQuery; tables and datasets don't."""
        if field == _COLUMN_NAME_FIELD:
            return f"LOWER({field}) = LOWER({placeholder})"
        return super()._catalog_match(field, placeholder)

    def _increment_watermark_parameter(
        self, watermark: date | datetime | str, data_type: object
    ) -> date | datetime | str:
        if isinstance(watermark, str):
            return watermark
        if str(data_type or "").strip().upper() == "TIMESTAMP":
            return watermark.astimezone(timezone.utc)
        return super()._increment_watermark_parameter(watermark, data_type)

    def get_last_modified(self, table: str) -> datetime | None:
        """Return last modification time from __TABLES__ metadata."""
        sql = (
            f"SELECT TIMESTAMP_MILLIS(last_modified_time) AS last_mod "
            f"FROM {self._dataset_metadata(_TABLES_METADATA)} "
            f"WHERE table_id = {self._quote_string(table)}"
        )
        try:
            rows = self._query(sql)
            if rows and rows[0]["last_mod"]:
                ts = rows[0]["last_mod"]
                if isinstance(ts, datetime):
                    return ts
                return datetime.fromisoformat(str(ts)).replace(tzinfo=timezone.utc)
        except Exception:
            pass
        return None


def _bigquery_parameter_type(value: object) -> str:
    """The BigQuery type a bound Python value is sent as."""
    if isinstance(value, datetime):
        return "TIMESTAMP" if value.tzinfo is not None else "DATETIME"
    if isinstance(value, date):
        return "DATE"
    if isinstance(value, bool):
        raise TypeError("Unsupported query parameter type: bool")
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, Decimal):
        return "NUMERIC"
    if isinstance(value, str):
        return "STRING"
    raise TypeError(f"Unsupported query parameter type: {type(value).__name__}")
