# Getting started

## Install

```bash
pip install scherlok
```

Requires Python 3.10+. Warehouse drivers are optional extras:

```bash
pip install "scherlok[bigquery]"    # BigQuery
pip install "scherlok[snowflake]"   # Snowflake
pip install "scherlok[mysql]"       # MySQL
pip install "scherlok[duckdb]"      # DuckDB (also needed for `scherlok demo`)
pip install "scherlok[dbt]"         # dbt project support
pip install "scherlok[schedule]"    # recurring cron watch
```

Or run the container image, which bundles every extra:

```bash
docker run --rm ghcr.io/rbmuller/scherlok:latest version
```

## Try it without a database

```bash
uvx --from "scherlok[duckdb]" scherlok demo
```

`scherlok demo` seeds a sample DuckDB warehouse in a temporary directory, learns a baseline, applies a "bad deploy" (60% of orders gone, e-mails nulled, free-text plans, a dropped column) and runs the real detectors. It never touches `~/.scherlok`. Add `--keep` to explore the files afterwards, or `--output json` to script it.

To demonstrate a single failure, run `scherlok demo --scenario schema` to drop a column.
Choose from `volume`, `nulls`, `cardinality`, and `schema`. Combine them with
`--scenario volume,nulls` or repeat the flag. The default, `all`, runs every failure.

## Three commands on your own data

```bash
scherlok connect postgres://user:pass@host/db   # connect once
scherlok investigate                              # learn your data
scherlok watch                                    # detect anomalies
```

The first `watch` after `investigate` compares against that baseline. Every run saves a new profile, so the baseline keeps learning, except from a run with a CRITICAL anomaly.

### Choosing the tables

The connection string names the dataset or schema, and every table in it is monitored. To monitor only some, name them when you connect:

```bash
scherlok connect bigquery://my-project/analytics --table orders --table customers
```

The names are checked against the connection first; an unknown one saves nothing. From then on `investigate`, `watch`, `ci`, `check`, `verify`, `status`, `report` and `dashboard` cover only those tables, as do the MCP `investigate`, `watch`, `check` and `verify` tools, and `scherlok config` shows them. A command's own `--table` (`tables` for an MCP tool) runs on the tables it names instead, for that run. Connecting again without `--table` monitors every table again.

The list holds names, so it applies to whichever connection is in use, `SCHERLOK_CONNECTION` included. A saved table the connection no longer has fails the run with exit code 1 before anything is profiled, rather than being skipped. Saved tables don't count as just built: only the tables `verify --table` names do. `scherlok dbt`, `dbt-run-and-watch` and `verify --dbt-project` take their tables from dbt, not from this list.

## When the baseline does not learn

A run that finds a CRITICAL anomaly on a table saves the anomaly but none of that table's profiles. The table keeps its baseline, so the alert repeats on every run until the data recovers, and the broken state never becomes the reference. Recovery needs no manual step: once the data is back, the next run passes and is learned again. WARNING and INFO findings are learned, as are the other tables of the same run.

This holds for `watch`, `ci`, `check`, `dbt`, `dbt-run-and-watch` and the MCP `watch`, `check` and `investigate` tools. `verify` never saves profiles at all. When the change is intended, such as a planned backfill or a new column, a person makes it the new normal with `scherlok accept`.

`freshness_critical` is the exception and is learned like a warning. Freshness compares a table's age with its age on the previous run, so keeping the old reading would report a table updated less often than it is watched, such as a weekly table watched daily, on every run until its next update.

A NULL rate that falls is at most a WARNING, however far it falls. Fewer NULLs is also what a fixed column looks like: a new column that was NULL in every row is learned as a WARNING, so a CRITICAL for its fix would fail every run after it.

## Accepting a change

```bash
scherlok accept --table orders --reason "Backfilled 2025 orders"
scherlok accept --table orders --table refunds --reason "New refunds flow" --yes
scherlok history --approvals [--output json]
```

`accept` profiles each table, compares it with the current baseline and shows the result: rows and columns before and after, and the anomalies the new state shows. On confirmation it saves the new state as the baseline and appends one row per table to the store's `baseline_approvals` table: the table, who approved (`git config user.email`, else `$USER`), the reason, the before/after summary and the time. `--reason` is required; `--yes` skips the prompt, for a workflow a person triggers. Answering no, or naming a table the connection can't see, changes nothing. A table without a baseline gets its first one.

The approvals table only grows: the store refuses to update or delete a row. `scherlok history --approvals` lists approvals, newest first; `--output json` prints the summaries in full.

`scherlok investigate` also overwrites baselines, those of every table it covers, without asking or recording anything. Prefer `accept` for a change someone should be able to trace.

### Locked baselines

```bash
scherlok config --baseline-locked       # or SCHERLOK_BASELINE_LOCKED=1
scherlok config --no-baseline-locked    # back to learning
```

With baselines locked, only `accept` writes them, including the first baseline of a new table. `watch`, `ci`, `check`, `dbt`, `dbt-run-and-watch` and the MCP `watch` and `check` tools still compare, alert, and save anomalies and run records, but no profiles; `investigate` and the MCP `investigate` tool refuse. Locking is off by default. `SCHERLOK_BASELINE_LOCKED` locks with any value but an empty string, `0`, `false`, `no` or `off`, and can't unlock a lock saved with `scherlok config`.

Each `accept` starts a new learning window for that table and connection. While locked, checks use fixed thresholds against the last accepted profile. Even after six approvals, only the latest reading is in the window, so the five samples needed for an adaptive baseline never accumulate. Older profiles remain visible in history.

`accept` is deliberately not an MCP tool, so an agent can't approve its own change with a tool call.

!!! warning "A guardrail, not a security boundary"
    An agent with shell access can run `scherlok accept` or `scherlok config --no-baseline-locked` itself, or edit the SQLite file. Real enforcement means running `scherlok verify` in CI against a store the agent has no credentials for, with `accept` run from a workflow a person triggers; see [CI/CD gate](ci-cd.md#accepting-a-change-from-ci).

## Run watch on a schedule

Install `scherlok[schedule]`, configure the connection and baseline as above, then:

```bash
scherlok watch --schedule "0 6 * * *" --explain
```

This runs at the **next 06:00 in the host's local time**, then daily. An anomaly's normal
exit status is logged for each run; it does not stop subsequent runs. `SIGINT`
or `SIGTERM` requests shutdown after the current run finishes. Missed ticks are
not replayed after a slow run. Without `--schedule`, `watch` still runs once.

The Docker image includes the schedule extra. With a previously configured
`~/.scherlok` directory mounted into the container, for example:

```bash
docker run --rm -v "$HOME/.scherlok:/home/scherlok/.scherlok" \
  ghcr.io/rbmuller/scherlok:latest watch --schedule "0 6 * * *"
```

The container defaults to UTC unless its local timezone has been configured.

`scherlok ci <url>` runs connect, investigate and watch in one step and sets the exit code; see [CI/CD gate](ci-cd.md).

## Where things live

| What | Where | Override |
|---|---|---|
| Connection string | `~/.scherlok/config.json` | `SCHERLOK_CONNECTION` |
| Tables to monitor (`connect --table`) | `~/.scherlok/config.json` | `--table` on each command |
| Dashboard theme (`config --theme`) | `~/.scherlok/config.json` | `--theme` on `dashboard` |
| Profiles and anomaly history | `~/.scherlok/profiles.db` (SQLite) | `scherlok config --store s3://...` or `SCHERLOK_STORE` |

Remote stores (`s3://`, `gs://`, `az://`) let CI runners and teammates share one baseline; the file is synced down before a run and back up after it.

One store can serve several databases. Each baseline belongs to the database it was learned from, so an `orders` table in staging and an `orders` table in production keep separate histories, and watching one never moves the other's baseline. `history`, `status`, `report` and `dashboard` show the configured connection's records only.

The database is identified by its *scope*: the adapter, host, port and path of the connection string, such as `postgresql://db.example.com/shop`, `snowflake://my-account/SHOP/PUBLIC` or `duckdb:///data/warehouse.duckdb`. The user, password, query string and fragment are never part of it. Spellings of one database share a scope: the adapter and host are lower-cased, `postgres://` counts as `postgresql://`, and the default port (5432, 3306) is dropped. Another host name or IP address for the same server is a new scope with a new baseline, so give every runner that shares a store the same connection string.

Records saved before scopes existed have none and keep counting for every connection, so an upgrade keeps its history; new records are saved under their scope. The exception is [`verify --against`](ci-cd.md#compare-a-build-with-production-verify-against), which compares a build with another database's baseline and reads only the records saved under that database's scope. A runner still on an older release saves records without a scope, which count for every connection again, so upgrade every runner that shares a store.

## What Scherlok stores

`profiles.db` holds aggregates and metadata only. No value read from a row of your tables is saved:

| Record | Fields |
|---|---|
| Volume | row count, time of the run |
| Schema | column names, types, nullability |
| Freshness | the table's last change and the hours since then, from the warehouse's last-modified time or from the latest value of a load-time column such as `updated_at`; where it came from (see [Freshness](connectors.md#freshness)) |
| Increment, when a supported load-time column exists | row count, per-column NULL counts and rates, numeric means for rows newer than the prior watermark, and a per-column watermark; this runs even when normal freshness comes from metadata. Rows with NULL load-time values are excluded; no increment profile is written on the first run or when no newer rows exist. Locked runs and `verify --ignore volume` skip increment scans |
| Distribution, per column | mean, standard deviation, NULL count, NULL rate, distinct count |
| Anomaly history | table, anomaly type, severity, message, detection time, id of the run that found it; the column involved, the metric with its baseline and current values (aggregates or column types), the change in percent and a fixed hint |
| Runs | command, Scherlok version, names of the tables checked, `--fail-on`, passed or failed, anomaly count per severity, start and end time; for `verify`, the scope given to `--against` and the checks `--ignore` left out |
| Baseline approvals | table, who approved, reason, row and column counts before and after, the accepted anomalies' types, severities and aggregates, time |
| Scope, on every profile, anomaly, run and approval | adapter, host, port and path of the connection, never credentials |

Anomaly messages quote the same aggregates and column names. Under `scherlok dbt` and `scherlok dbt-run-and-watch` they also name the downstream dbt models and exposures, with the exposure owners declared in your dbt project.

An aggregate can still give a value away on a tiny table: the mean of a one-row column is that row's value. The freshness of a table dated by a load-time column is that column's latest value, so only load and update timestamps are read for it. Increment profiles use that saved watermark with a strict `>` filter: rows with equal or earlier timestamps are not included, and an updated row is included again only when its load-time value advances. Prefer a timestamp column for more than one load per day or late-arriving rows: a DATE watermark cannot distinguish another load on the same day, and rows arriving with an earlier timestamp fall behind the cursor. Update-time columns remain supported as a fallback, but findings based on them are capped at WARNING. Column-level increment findings need batches of at least 20 rows; volume findings stay at WARNING until five varied batches form an adaptive baseline. A critical increment is reported on the batch's run and isn't repeated once its cursor advances.

Older releases also saved each column's five most frequent values and its minimum and maximum (`top_values`, `min`, `max`). The first time an upgraded Scherlok opens a store, it deletes those fields and rewrites the file with SQLite's `VACUUM`, so they do not linger in free space; a remote store is cleaned on its next sync. Copies made before that still hold the values, including backups and older object versions in a versioned bucket: delete them yourself. A runner still on an older release that writes to the same store saves new values again, so upgrade every runner that shares it.

## Everyday commands

```
scherlok status [--output json]    Health per table
scherlok history [--days N]        Past anomalies
scherlok history --runs            Every run, passing or not
scherlok history --approvals       Every baseline change a person accepted
scherlok accept --table T --reason "..."   Make the current state the baseline
scherlok report [--output json]    Detailed profile summary
scherlok dashboard --out report.html   Self-contained HTML report
scherlok config                    Current settings
scherlok config --theme auto|dark|light  Default dashboard theme
```

Add `--verbose` for timings or `--quiet` to print only anomalies.
