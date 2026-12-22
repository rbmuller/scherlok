# Connectors

| Database | Extra | Connection string |
|---|---|---|
| PostgreSQL | built in | `postgres://user:pass@host:5432/db`, or `…/db/schema` for a schema other than `public` |
| BigQuery | `scherlok[bigquery]` | `bigquery://project-id/dataset-name` |
| Snowflake | `scherlok[snowflake]` | `snowflake://account/database/schema` (credentials via `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`) |
| MySQL | `scherlok[mysql]` | `mysql://user:pass@host:3306/dbname` |
| DuckDB | `scherlok[duckdb]` | `duckdb:///path/to/file.db` or `duckdb:///:memory:` |
| MotherDuck | `scherlok[duckdb]` | `duckdb://md:my_db` or `duckdb:///md:my_db` (ASCII letters, digits, underscores and hyphens only). Set `motherduck_token` in the environment. Only the named database is attached. |
| Databricks (experimental) | `scherlok[databricks]` | `databricks://workspace.example?http_path=%2Fsql%2F1&catalog=main&schema=analytics`. Set `DATABRICKS_TOKEN` in the environment. Please [report live workspace results](https://github.com/rbmuller/scherlok/issues/37). |

For a dbt-duckdb target outside `main`, append `/@schema/<name>` to the file URL, for example `duckdb:///path/to/file.db/@schema/dev`. URL-encode special characters in the schema name. The dbt profile resolver uses the target schema automatically.

Every connector profiles through metadata and aggregate queries only (`information_schema`, `COUNT`, `COUNT(DISTINCT)`, `AVG`, `STDDEV`, and `MAX` of a load-time column for freshness). When a recognized load-time column exists, Scherlok also aggregates rows whose value is greater than that column's saved watermark, whether normal freshness comes from metadata or the column. For increment profiles, insertion/load-time columns are preferred; if only `updated_at`, `modified_at` or `dbt_updated_at` is available, findings are capped at WARNING because updates may move existing rows into a later batch. The first run seeds one watermark per load-time column. On later runs, one filtered aggregate query returns the new row count, NULL counts and rates, numeric means, and the maximum load-time value from the same query snapshot; the maximum becomes the next watermark. A run with no newer rows does not create an increment profile or change its watermark. Failed scans log their error and leave the cursor in place. Locked runs and `verify --ignore volume` skip increment scans. Scherlok never copies rows out of your warehouse, and the profile store keeps aggregates and load-time watermarks only: see [What Scherlok stores](getting-started.md#what-scherlok-stores).

[`scherlok reconcile`](reconcile.md) works on every connector with the same aggregate-only queries, and accepts schema-qualified names (`raw.orders`). On BigQuery and Snowflake it scans both tables in full; see [its cost](reconcile.md#cost-on-bigquery-and-snowflake).

Want another warehouse? The connector interface is in `src/scherlok/connectors/base.py`.

## Freshness

Freshness compares how long ago a table changed with how long ago it had changed on the previous run. Where that time comes from depends on the warehouse:

| Database | Read first | Then |
|---|---|---|
| BigQuery | the table's `last_modified_time` | the load-time column |
| Snowflake | `LAST_ALTERED` in `INFORMATION_SCHEMA.TABLES` | the load-time column |
| PostgreSQL | the load-time column | the latest vacuum or analyze in `pg_stat_user_tables`, which only moves after enough rows change |
| MySQL | the load-time column | `UPDATE_TIME` in `information_schema.TABLES`, cached for `information_schema_stats_expiry` (a day by default) |
| DuckDB | the load-time column | nothing: DuckDB keeps no modification time |
| Databricks | the load-time column | the latest data-writing Delta history operation, or catalog `last_altered` |

The load-time column is `MAX()` of one timestamp or date column, in one query: the first of `updated_at`, `modified_at`, `dbt_updated_at`, `loaded_at`, `_loaded_at`, `_etl_loaded_at`, `synced_at`, `_fivetran_synced`, `_airbyte_extracted_at`, `_sdc_batched_at`, `ingested_at`, `inserted_at` and `created_at` the table has, in any case. No other column is read: the age Scherlok saves gives the column's latest value away, and names such as `expires_at`, `deleted_at` or `last_login_at` say nothing about loads. A timestamp without a time zone is read as UTC; MySQL sessions run in UTC, so `TIMESTAMP` columns arrive in UTC. A column the warehouse can't aggregate, such as a BigQuery table that requires a partition filter, falls back to the metadata.

Each profile records where its age came from (`freshness_source`: `metadata` or `column`, and `freshness_column`), and a run is only compared with a run that read the same thing. The first run after an upgrade that switches a table to its column compares nothing, and the next one does. An alert based on a column names it: `(… 6.0x overdue; based on updated_at)`.

With enough history, scheduled freshness compares the age with the largest usual age at the same UTC hour of the week or either neighbouring hour. It excludes readings from the last 12 hours. A second missed load at the same hour of the week can go unreported for up to five weeks, until the first miss leaves the window. If load times vary by more than an hour, a load arriving later than any seen at that hour in the window can still alert.

The increment profile uses `WHERE <load_time_column> > <previous watermark>`. The bound watermark matches the column type (`DATE`, `DATETIME` or `TIMESTAMP`); sub-microsecond timestamp precision is retained when a connector returns it, and naive timestamps and datetimes keep the UTC interpretation used by freshness. A watermark more than five minutes in the future is rejected so a sentinel or skewed clock cannot stop future scans. Before five varied increments establish an adaptive baseline, CRITICAL findings are capped at WARNING. Per-column NULL-rate and mean findings need at least 20 rows in the current batch, since smaller samples make those rates unstable. Increment findings use their own structured metrics and wording; a critical batch is reported once, then the cursor moves on. Rows with equal or earlier timestamps are not included; updated rows are included again only if their timestamp advances. Rows whose load-time value is NULL are also excluded from increment profiles and remain visible only in the cumulative table profile. A DATE column has day-level precision: once the cursor reaches a date, later rows carrying that same date cannot be distinguished and are skipped. Late-arriving rows with earlier timestamps are skipped too. Use a timestamp column for tables that can load several times daily or receive late data. Initial watermark seeding reads the column's maximum once; each later increment scan carries its next watermark in the aggregate result, so rows written during a run are not counted twice. This requires an extra filtered aggregate scan per run and can benefit from an index or partition on the load-time column.

## BigQuery notes

--8<-- "src/scherlok/connectors/bigquery.md"
