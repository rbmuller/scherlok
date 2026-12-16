"""Local SQLite profile storage."""

import json
import sqlite3
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from scherlok.config import SCHERLOK_DIR, make_private_dir
from scherlok.detector.fields import anomaly_details

PROFILES_DB = SCHERLOK_DIR / "profiles.db"

DISTRIBUTION_PROFILE_PREFIX = "distribution:"
RAW_VALUE_KEYS = ("top_values", "min", "max")
# Nullable JSON column holding an anomaly's structured fields (#108).
ANOMALY_DETAILS_COLUMN = "details"

SCOPE_COLUMN = "scope"
SCOPED_TABLES = ("profiles", "anomalies")
# Limits a read to the store's scope plus, unless the store excludes them, the
# unscoped rows older releases wrote; a store opened without a scope reads
# every row. Takes the scope twice, then whether unscoped rows count.
SCOPE_FILTER_SQL = (
    f"(? IS NULL OR {SCOPE_COLUMN} = ? OR ({SCOPE_COLUMN} IS NULL AND ?))"
)

# The base schema, as the first release wrote it. Never edit it: later columns
# and tables come from MIGRATIONS, so a store of any age ends up the same.
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS profiles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    profile_type TEXT NOT NULL,
    data TEXT NOT NULL,
    created_at TEXT NOT NULL
)
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_profiles_lookup
ON profiles (table_name, profile_type, created_at DESC)
"""

CREATE_ANOMALIES_SQL = """
CREATE TABLE IF NOT EXISTS anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    anomaly_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    detected_at TEXT NOT NULL
)
"""

CREATE_ANOMALIES_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_anomalies_lookup
ON anomalies (table_name, detected_at DESC)
"""

RUN_ID_COLUMN = "run_id"
RUN_TABLES_KEY = "tables"
RUN_PASSED_KEY = "passed"
# The scope `verify --against` took the baseline from, and the checks
# `verify --ignore` skipped (#110). Every other run has None and [].
RUN_AGAINST_KEY = "against"
RUN_IGNORED_KEY = "ignored"
# Run columns that hold a JSON list.
RUN_LIST_COLUMNS = (RUN_TABLES_KEY, RUN_IGNORED_KEY)
# One row per run (#115), in the order `scherlok history --runs --output json`
# and `scherlok verify --record` print them.
RUN_COLUMNS = (
    RUN_ID_COLUMN,
    "command",
    SCOPE_COLUMN,
    "scherlok_version",
    RUN_TABLES_KEY,
    RUN_PASSED_KEY,
    "fail_on",
    "critical",
    "warning",
    "info",
    "started_at",
    "finished_at",
    RUN_AGAINST_KEY,
    RUN_IGNORED_KEY,
)

CREATE_RUNS_SQL = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    command TEXT NOT NULL,
    scope TEXT,
    scherlok_version TEXT NOT NULL,
    tables TEXT NOT NULL,
    passed INTEGER NOT NULL,
    fail_on TEXT NOT NULL,
    critical INTEGER NOT NULL,
    warning INTEGER NOT NULL,
    info INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL
)
"""

CREATE_RUNS_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started_at DESC)
"""

APPROVALS_TABLE = "baseline_approvals"
APPROVAL_BEFORE_KEY = "before_summary"
APPROVAL_AFTER_KEY = "after_summary"
APPROVAL_SUMMARY_KEYS = (APPROVAL_BEFORE_KEY, APPROVAL_AFTER_KEY)
# One row per table `scherlok accept` made the new baseline (#109), in the
# order `scherlok history --approvals --output json` prints them. The two
# summaries hold JSON; the "before" one is NULL when there was no baseline.
APPROVAL_COLUMNS = (
    "table_name",
    SCOPE_COLUMN,
    "approved_by",
    "reason",
    APPROVAL_BEFORE_KEY,
    APPROVAL_AFTER_KEY,
    "approved_at",
)

CREATE_APPROVALS_SQL = f"""
CREATE TABLE IF NOT EXISTS {APPROVALS_TABLE} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    scope TEXT,
    approved_by TEXT NOT NULL,
    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
    before_summary TEXT,
    after_summary TEXT NOT NULL,
    approved_at TEXT NOT NULL
)
"""

CREATE_APPROVALS_INDEX_SQL = f"""
CREATE INDEX IF NOT EXISTS idx_approvals_approved ON {APPROVALS_TABLE} (approved_at DESC)
"""

APPEND_ONLY_ERROR = f"{APPROVALS_TABLE} is append-only"
# Approvals are an audit trail: a row is never changed or removed through
# SQL. A guardrail only, since anyone who can write the file can drop these.
CREATE_APPROVALS_APPEND_ONLY_SQL = tuple(
    f"""
CREATE TRIGGER IF NOT EXISTS {APPROVALS_TABLE}_no_{statement.lower()}
BEFORE {statement} ON {APPROVALS_TABLE}
BEGIN
    SELECT RAISE(ABORT, '{APPEND_ONLY_ERROR}');
END
"""
    for statement in ("UPDATE", "DELETE")
)


def _strip_raw_distribution_values(conn: sqlite3.Connection) -> None:
    """Drop the column values older releases kept in distribution profiles (#114)."""
    rows = conn.execute(
        "SELECT id, data FROM profiles WHERE profile_type LIKE ?",
        (f"{DISTRIBUTION_PROFILE_PREFIX}%",),
    ).fetchall()
    for row in rows:
        profile = json.loads(row["data"])
        if not any(key in profile for key in RAW_VALUE_KEYS):
            continue
        for key in RAW_VALUE_KEYS:
            profile.pop(key, None)
        conn.execute(
            "UPDATE profiles SET data = ? WHERE id = ?",
            (json.dumps(profile, default=str), row["id"]),
        )


def _add_column(conn: sqlite3.Connection, table: str, column: str, declaration: str) -> None:
    """Add a column unless the table already has it, so a migration can run twice."""
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def _add_scope_columns(conn: sqlite3.Connection) -> None:
    """Record which database each profile and anomaly came from (#110).

    Rows already in the store keep a NULL scope, which matches every
    connection, so an upgrade keeps the history it had.
    """
    for table in SCOPED_TABLES:
        _add_column(conn, table, SCOPE_COLUMN, "TEXT")


def _add_runs(conn: sqlite3.Connection) -> None:
    """Record every run, passing or not, and the run each anomaly came from (#115).

    Anomalies already in the store keep a NULL run_id: no run recorded them.
    """
    conn.execute(CREATE_RUNS_SQL)
    conn.execute(CREATE_RUNS_INDEX_SQL)
    _add_column(conn, "anomalies", RUN_ID_COLUMN, "TEXT")


def _add_anomaly_details_column(conn: sqlite3.Connection) -> None:
    """Add the nullable JSON ``details`` column to anomalies (#108).

    Rows saved before it existed keep NULL there and read back with every
    structured field set to None.
    """
    _add_column(conn, "anomalies", ANOMALY_DETAILS_COLUMN, "TEXT")


def _add_baseline_approvals(conn: sqlite3.Connection) -> None:
    """Record every baseline a person accepted with `scherlok accept` (#109)."""
    conn.execute(CREATE_APPROVALS_SQL)
    conn.execute(CREATE_APPROVALS_INDEX_SQL)
    for trigger in CREATE_APPROVALS_APPEND_ONLY_SQL:
        conn.execute(trigger)


def _add_run_comparison_columns(conn: sqlite3.Connection) -> None:
    """Record what a `verify` run compared against and what it skipped (#110).

    Runs already in the store, and runs an older release saves, get no
    ``against`` and an empty ``ignored`` list: they compared with their own
    baseline and skipped nothing.
    """
    _add_column(conn, "runs", RUN_AGAINST_KEY, "TEXT")
    _add_column(conn, "runs", RUN_IGNORED_KEY, "TEXT NOT NULL DEFAULT '[]'")


# Ordered store migrations. PRAGMA user_version records how many a store has
# applied, so add a migration by appending a function that takes the
# connection; never reorder or remove one. Every migration must be idempotent:
# it also runs on brand-new stores, and runs again if a later step fails.
MIGRATIONS: tuple[Callable[[sqlite3.Connection], None], ...] = (
    _strip_raw_distribution_values,  # user_version 1
    _add_scope_columns,  # user_version 2
    _add_runs,  # user_version 3
    _add_anomaly_details_column,  # user_version 4
    _add_baseline_approvals,  # user_version 5
    _add_run_comparison_columns,  # user_version 6
)


class ProfileStore:
    """SQLite-backed storage for data profiles.

    ``scope`` names the database the profiles come from (see
    ``service.connection_scope``), so two databases with an ``orders`` table
    keep separate baselines in one store. Saves are tagged with it, and reads
    see the rows of that scope plus the unscoped rows older releases wrote.
    With ``include_unscoped=False`` reads see the rows of that scope alone,
    for a caller that must know which database a baseline came from.
    Without a scope, saves are unscoped and reads see every row.
    """

    def __init__(
        self,
        db_path: Path | None = None,
        *,
        scope: str | None = None,
        include_unscoped: bool = True,
    ) -> None:
        self._db_path = db_path or PROFILES_DB
        self._scope = scope
        self._include_unscoped = include_unscoped
        make_private_dir(self._db_path.parent)
        self._conn = sqlite3.connect(str(self._db_path))
        self._conn.row_factory = sqlite3.Row
        self._init_db()
        self._migrate()

    @property
    def scope(self) -> str | None:
        """The database this store reads and writes for, or None for every one."""
        return self._scope

    def _scope_params(self) -> tuple[str | None, str | None, bool]:
        """Parameters for one SCOPE_FILTER_SQL."""
        return self._scope, self._scope, self._include_unscoped

    def _init_db(self) -> None:
        """Create tables and indexes if they don't exist."""
        self._conn.execute(CREATE_TABLE_SQL)
        self._conn.execute(CREATE_INDEX_SQL)
        self._conn.execute(CREATE_ANOMALIES_SQL)
        self._conn.execute(CREATE_ANOMALIES_INDEX_SQL)
        self._conn.commit()

    def _migrate(self) -> None:
        """Apply pending MIGRATIONS in one transaction, then VACUUM.

        A store written by a newer Scherlok has a higher user_version than
        this code knows about; it is left untouched, never downgraded.
        """
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        pending = MIGRATIONS[version:]
        if not pending:
            return
        with self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            for migration in pending:
                migration(self._conn)
        # VACUUM rewrites the file so replaced data does not linger in free
        # pages. It cannot run inside a transaction, and the version is only
        # bumped once it succeeds, so a failed VACUUM is retried on next open.
        self._conn.execute("VACUUM")
        self._conn.execute(f"PRAGMA user_version = {len(MIGRATIONS)}")

    def save_profile(self, table_name: str, profile_type: str, data: dict) -> None:
        """Save a profile snapshot to the store."""
        self.save_profiles(table_name, [(profile_type, data)])

    def save_profiles(
        self,
        table_name: str,
        profiles: Sequence[tuple[str, dict]],
    ) -> None:
        """Save related profile snapshots as one all-or-nothing transaction."""
        if not profiles:
            return

        insert_sql = (
            f"INSERT INTO profiles (table_name, profile_type, data, created_at, {SCOPE_COLUMN}) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            for profile_type, data in profiles:
                self._conn.execute(
                    insert_sql,
                    (
                        table_name,
                        profile_type,
                        json.dumps(data, default=str),
                        datetime.now(timezone.utc).isoformat(),
                        self._scope,
                    ),
                )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

    def get_latest_profile(self, table_name: str, profile_type: str) -> dict[str, Any] | None:
        """Get the most recent profile for a table and type."""
        row = self._conn.execute(
            "SELECT data FROM profiles "
            f"WHERE table_name = ? AND profile_type = ? AND {SCOPE_FILTER_SQL} "
            "ORDER BY created_at DESC LIMIT 1",
            (table_name, profile_type, *self._scope_params()),
        ).fetchone()
        if row:
            return json.loads(row["data"])
        return None

    def get_profile_history(
        self,
        table_name: str,
        profile_type: str,
        days: int | None = 30,
        *,
        limit: int | None = None,
        since: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get historical profiles, including any at the ISO timestamp ``since``."""
        query = (
            "SELECT data, created_at FROM profiles "
            f"WHERE table_name = ? AND profile_type = ? AND {SCOPE_FILTER_SQL}"
        )
        params: list[Any] = [table_name, profile_type, *self._scope_params()]
        if days is not None:
            cutoff = datetime.now(timezone.utc).isoformat()
            query += " AND created_at >= datetime(?, '-' || ? || ' days')"
            params.extend([cutoff, days])
        if since is not None:
            query += " AND created_at >= ?"
            params.append(since)
        query += " ORDER BY created_at DESC"
        if limit is not None:
            query += " LIMIT ?"
            params.append(limit)

        rows = self._conn.execute(query, params).fetchall()
        return [
            {**json.loads(row["data"]), "_created_at": row["created_at"]}
            for row in rows
        ]

    def has_profiles(self) -> bool:
        """True when this store reads at least one profile, of any table."""
        row = self._conn.execute(
            f"SELECT 1 FROM profiles WHERE {SCOPE_FILTER_SQL} LIMIT 1",
            self._scope_params(),
        ).fetchone()
        return row is not None

    def save_anomalies(self, anomalies: list[dict], run_id: str | None = None) -> None:
        """Save detected anomalies to history, tagged with the run that found them.

        The structured fields (#108) are kept as JSON in ``details``.
        """
        now = datetime.now(timezone.utc).isoformat()
        for a in anomalies:
            self._conn.execute(
                "INSERT INTO anomalies (table_name, anomaly_type, severity, message, detected_at, "
                f"{SCOPE_COLUMN}, {RUN_ID_COLUMN}, {ANOMALY_DETAILS_COLUMN}) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    a["table"],
                    a["type"],
                    a["severity"].value,
                    a["message"],
                    now,
                    self._scope,
                    run_id,
                    json.dumps(anomaly_details(a), default=str),
                ),
            )
        self._conn.commit()

    def get_anomaly_history(self, days: int = 30) -> list[dict[str, Any]]:
        """Get anomaly history for the last N days, with the structured fields."""
        cutoff = datetime.now(timezone.utc).isoformat()
        rows = self._conn.execute(
            "SELECT table_name, anomaly_type, severity, message, detected_at, "
            f"{RUN_ID_COLUMN}, {ANOMALY_DETAILS_COLUMN} "
            "FROM anomalies "
            f"WHERE detected_at >= datetime(?, '-' || ? || ' days') AND {SCOPE_FILTER_SQL} "
            "ORDER BY detected_at DESC",
            (cutoff, days, *self._scope_params()),
        ).fetchall()
        return [
            {
                "table": row["table_name"],
                "type": row["anomaly_type"],
                "severity": row["severity"],
                "message": row["message"],
                "detected_at": row["detected_at"],
                RUN_ID_COLUMN: row[RUN_ID_COLUMN],
                **anomaly_details(
                    json.loads(row[ANOMALY_DETAILS_COLUMN]) if row[ANOMALY_DETAILS_COLUMN] else {}
                ),
            }
            for row in rows
        ]

    def save_run(self, record: dict[str, Any]) -> None:
        """Save one run record, keyed like RUN_COLUMNS (see `scherlok.runs`)."""
        row = {**record, **{key: json.dumps(record[key]) for key in RUN_LIST_COLUMNS}}
        placeholders = ", ".join("?" for _ in RUN_COLUMNS)
        self._conn.execute(
            f"INSERT INTO runs ({', '.join(RUN_COLUMNS)}) VALUES ({placeholders})",
            [row[column] for column in RUN_COLUMNS],
        )
        self._conn.commit()

    def get_runs(self, days: int = 30) -> list[dict[str, Any]]:
        """Runs started in the last N days, newest first, as save_run took them."""
        cutoff = datetime.now(timezone.utc).isoformat()
        rows = self._conn.execute(
            f"SELECT {', '.join(RUN_COLUMNS)} FROM runs "
            f"WHERE started_at >= datetime(?, '-' || ? || ' days') AND {SCOPE_FILTER_SQL} "
            "ORDER BY started_at DESC",
            (cutoff, days, *self._scope_params()),
        ).fetchall()
        return [
            {
                **dict(row),
                **{key: json.loads(row[key]) for key in RUN_LIST_COLUMNS},
                RUN_PASSED_KEY: bool(row[RUN_PASSED_KEY]),
            }
            for row in rows
        ]

    def save_approval(self, approval: dict[str, Any]) -> None:
        """Append one approval, keyed like APPROVAL_COLUMNS (see `scherlok.approvals`).

        The table only grows: updating or deleting a row is refused.
        """
        row = {
            **approval,
            **{
                key: None if approval[key] is None else json.dumps(approval[key], default=str)
                for key in APPROVAL_SUMMARY_KEYS
            },
        }
        placeholders = ", ".join("?" for _ in APPROVAL_COLUMNS)
        self._conn.execute(
            f"INSERT INTO {APPROVALS_TABLE} ({', '.join(APPROVAL_COLUMNS)}) "
            f"VALUES ({placeholders})",
            [row[column] for column in APPROVAL_COLUMNS],
        )
        self._conn.commit()

    def latest_approval_time(self, table_name: str) -> str | None:
        """Start learning at the latest acceptance for this table and connection."""
        row = self._conn.execute(
            f"SELECT MAX(approved_at) FROM {APPROVALS_TABLE} "
            f"WHERE table_name = ? AND {SCOPE_COLUMN} IS ?",
            (table_name, self._scope),
        ).fetchone()
        return row[0]

    def get_approvals(self, days: int = 30) -> list[dict[str, Any]]:
        """Approvals of the last N days, newest first, as save_approval took them."""
        cutoff = datetime.now(timezone.utc).isoformat()
        rows = self._conn.execute(
            f"SELECT {', '.join(APPROVAL_COLUMNS)} FROM {APPROVALS_TABLE} "
            f"WHERE approved_at >= datetime(?, '-' || ? || ' days') AND {SCOPE_FILTER_SQL} "
            "ORDER BY approved_at DESC, id DESC",
            (cutoff, days, *self._scope_params()),
        ).fetchall()
        return [
            {
                **dict(row),
                **{
                    key: None if row[key] is None else json.loads(row[key])
                    for key in APPROVAL_SUMMARY_KEYS
                },
            }
            for row in rows
        ]

    def get_latest_anomaly_per_table(self) -> dict[str, dict[str, str]]:
        """Latest anomaly for every table in one query.

        Latest means highest detected_at, with the anomaly id as the
        deterministic tie-breaker when timestamps match. No history
        window: a table that fired long ago still reports it.
        """
        rows = self._conn.execute(
            "SELECT table_name, anomaly_type, severity, detected_at FROM ("
            "SELECT table_name, anomaly_type, severity, detected_at, "
            "ROW_NUMBER() OVER (PARTITION BY table_name "
            f"ORDER BY detected_at DESC, id DESC) AS rn FROM anomalies WHERE {SCOPE_FILTER_SQL}"
            ") WHERE rn = 1",
            self._scope_params(),
        ).fetchall()
        return {
            row["table_name"]: {
                "type": row["anomaly_type"],
                "severity": row["severity"],
                "detected_at": row["detected_at"],
            }
            for row in rows
        }

    def close(self) -> None:
        """Close the database connection."""
        self._conn.close()
