"""Sync operation tracking.

This module tracks sync operations (pulls/pushes) and per-message results.
Data is ephemeral (not Git-tracked) but valuable for debugging and UI display.

Database: syncs.db
- sync_runs: Aggregate stats for each pull/push command
- sync_run_messages: Per-UID result for each sync run (fetched, skipped, failed)
"""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

SYNCS_DB = "syncs.db"


@dataclass
class SyncRun:
    """Record of a sync operation (pull or push command)."""
    id: int
    operation: str  # 'pull' or 'push'
    account: str
    folder: str
    started_at: datetime
    ended_at: datetime | None
    status: str  # 'running', 'completed', 'aborted', 'failed'
    total: int  # total messages to process
    fetched: int  # new messages fetched
    skipped: int  # duplicates skipped
    failed: int  # failures
    error_message: str | None  # if aborted/failed, why


@dataclass
class SyncRunMessage:
    """Record of a single message in a sync run."""
    run_id: int
    uid: int
    result: str  # 'fetched', 'skipped', 'failed'
    path: str | None  # file path for fetched messages
    error: str | None  # error message for failed messages
    content_hash: str | None  # for dedup tracking
    message_id: str | None  # email Message-ID header
    recorded_at: datetime | None = None  # when processed


@dataclass
class RecentSyncMessage:
    """Recent sync message with folder context for API display."""
    uid: int
    folder: str
    path: str | None
    synced_at: datetime
    result: str  # 'fetched', 'skipped', 'failed'
    error: str | None
    message_id: str | None = None


class SyncsDB:
    """SQLite database for tracking sync operations.

    This is separate from the file index (index.db) and UID tracking (uids.db)
    because sync history is ephemeral operational data, not critical for
    incremental sync correctness.
    """

    def __init__(self, eml_dir: Path):
        """Initialize SyncsDB.

        Args:
            eml_dir: Path to .eml directory (e.g., /path/to/project/.eml)
        """
        self._eml_dir = eml_dir
        self._db_path = eml_dir / SYNCS_DB
        self._conn: sqlite3.Connection | None = None

    @property
    def db_path(self) -> Path:
        return self._db_path

    def connect(self, check_same_thread: bool = True) -> None:
        """Open database connection and create schema if needed.

        Args:
            check_same_thread: If False, allow connection from multiple threads.
                               Use this when sharing connection across workers.
        """
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self._db_path,
            timeout=30.0,
            check_same_thread=check_same_thread,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._create_schema()

    def disconnect(self) -> None:
        """Close database connection."""
        if self._conn:
            self._conn.close()
            self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if not self._conn:
            raise RuntimeError("Not connected to syncs.db")
        return self._conn

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *args):
        self.disconnect()

    def _create_schema(self) -> None:
        """Create database schema."""
        self.conn.executescript("""
            -- Sync runs: first-class record of each pull/push operation
            CREATE TABLE IF NOT EXISTS sync_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                operation TEXT NOT NULL,  -- 'pull' or 'push'
                account TEXT NOT NULL,
                folder TEXT NOT NULL,
                started_at TEXT NOT NULL,
                ended_at TEXT,
                status TEXT NOT NULL DEFAULT 'running',  -- 'running', 'completed', 'aborted', 'failed'
                total INTEGER DEFAULT 0,
                fetched INTEGER DEFAULT 0,
                skipped INTEGER DEFAULT 0,
                failed INTEGER DEFAULT 0,
                error_message TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_sync_runs_started
                ON sync_runs(started_at DESC);

            CREATE INDEX IF NOT EXISTS idx_sync_runs_account_folder
                ON sync_runs(account, folder);

            -- Per-message results for each sync run
            CREATE TABLE IF NOT EXISTS sync_run_messages (
                run_id INTEGER NOT NULL REFERENCES sync_runs(id),
                uid INTEGER NOT NULL,
                result TEXT NOT NULL,  -- 'fetched', 'skipped', 'failed'
                path TEXT,  -- file path for fetched messages
                error TEXT,  -- error message for failed
                content_hash TEXT,  -- for dedup tracking
                message_id TEXT,  -- email Message-ID header
                recorded_at TEXT,  -- when this message was processed
                PRIMARY KEY (run_id, uid)
            );

            CREATE INDEX IF NOT EXISTS idx_sync_run_messages_result
                ON sync_run_messages(run_id, result);

            -- Index for pending retries query (find UIDs by result)
            CREATE INDEX IF NOT EXISTS idx_sync_run_messages_uid_result
                ON sync_run_messages(uid, result);

            -- Canonical tracking of pushed Message-IDs (replaces pushed/*.txt)
            CREATE TABLE IF NOT EXISTS pushed_ids (
                message_id TEXT NOT NULL,
                dest_account TEXT NOT NULL,
                dest_folder TEXT NOT NULL,
                pushed_at TEXT NOT NULL,
                PRIMARY KEY (message_id, dest_account, dest_folder)
            );

            CREATE INDEX IF NOT EXISTS idx_pushed_ids_account_folder
                ON pushed_ids(dest_account, dest_folder);

            -- Live progress for web UI (ephemeral, one row per active sync)
            CREATE TABLE IF NOT EXISTS live_progress (
                run_id INTEGER PRIMARY KEY REFERENCES sync_runs(id),
                total_msgs INTEGER DEFAULT 0,
                done_msgs INTEGER DEFAULT 0,
                pushed INTEGER DEFAULT 0,
                skipped INTEGER DEFAULT 0,
                failed INTEGER DEFAULT 0,
                rate REAL DEFAULT 0,
                eta_seconds INTEGER DEFAULT 0,
                started_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                folders_json TEXT,  -- JSON: [{name, total, done, status}, ...]
                workers_json TEXT   -- JSON: [{id, status, folder, progress, total}, ...]
            );
        """)
        self.conn.commit()

        # Migrations for existing databases
        self._migrate_schema()

    def _migrate_schema(self) -> None:
        """Apply schema migrations for existing databases."""
        # Add recorded_at column to sync_run_messages if missing
        cur = self.conn.execute("PRAGMA table_info(sync_run_messages)")
        columns = {row["name"] for row in cur}
        if "recorded_at" not in columns:
            self.conn.execute("ALTER TABLE sync_run_messages ADD COLUMN recorded_at TEXT")
            self.conn.commit()

    # -------------------------------------------------------------------------
    # Sync runs - first-class tracking of pull/push operations
    # -------------------------------------------------------------------------

    def start_sync_run(
        self,
        operation: str,
        account: str,
        folder: str,
        total: int = 0,
    ) -> int:
        """Start a new sync run and return its ID.

        Args:
            operation: 'pull' or 'push'
            account: Account name
            folder: Folder name
            total: Total messages to process

        Returns:
            Sync run ID
        """
        now = datetime.now().isoformat()
        cur = self.conn.execute("""
            INSERT INTO sync_runs (operation, account, folder, started_at, status, total)
            VALUES (?, ?, ?, ?, 'running', ?)
        """, (operation, account, folder, now, total))
        self.conn.commit()
        return cur.lastrowid

    def update_sync_run(
        self,
        sync_run_id: int,
        total: int | None = None,
        fetched: int | None = None,
        skipped: int | None = None,
        failed: int | None = None,
    ) -> None:
        """Update sync run progress.

        Args:
            sync_run_id: Sync run ID
            total: Total messages (if updated)
            fetched: New messages fetched
            skipped: Duplicates skipped
            failed: Failures
        """
        updates = []
        params = []
        if total is not None:
            updates.append("total = ?")
            params.append(total)
        if fetched is not None:
            updates.append("fetched = ?")
            params.append(fetched)
        if skipped is not None:
            updates.append("skipped = ?")
            params.append(skipped)
        if failed is not None:
            updates.append("failed = ?")
            params.append(failed)

        if updates:
            params.append(sync_run_id)
            self.conn.execute(f"""
                UPDATE sync_runs SET {', '.join(updates)} WHERE id = ?
            """, params)
            self.conn.commit()

    def end_sync_run(
        self,
        sync_run_id: int,
        status: str,
        error_message: str | None = None,
    ) -> None:
        """End a sync run.

        Args:
            sync_run_id: Sync run ID
            status: Final status ('completed', 'aborted', 'failed')
            error_message: Error message if aborted/failed
        """
        now = datetime.now().isoformat()
        self.conn.execute("""
            UPDATE sync_runs
            SET ended_at = ?, status = ?, error_message = ?
            WHERE id = ?
        """, (now, status, error_message, sync_run_id))
        self.conn.commit()

    def get_sync_run(self, sync_run_id: int) -> SyncRun | None:
        """Get a sync run by ID, with live_progress for running syncs."""
        cur = self.conn.execute("""
            SELECT
                sr.id, sr.operation, sr.account, sr.folder, sr.started_at, sr.ended_at,
                sr.status, sr.error_message,
                COALESCE(lp.total_msgs, sr.total) as total,
                COALESCE(lp.pushed, sr.fetched) as fetched,
                COALESCE(lp.skipped, sr.skipped) as skipped,
                COALESCE(lp.failed, sr.failed) as failed
            FROM sync_runs sr
            LEFT JOIN live_progress lp ON sr.id = lp.run_id AND sr.status = 'running'
            WHERE sr.id = ?
        """, (sync_run_id,))
        row = cur.fetchone()
        if not row:
            return None
        return self._row_to_sync_run(row)

    def get_recent_sync_runs(
        self,
        limit: int = 20,
        offset: int = 0,
        account: str | None = None,
        folder: str | None = None,
        operation: str | None = None,
    ) -> list[SyncRun]:
        """Get recent sync runs.

        Args:
            limit: Max number to return
            offset: Number to skip (for pagination)
            account: Optional account filter
            folder: Optional folder filter
            operation: Optional operation filter ('pull' or 'push')

        Returns:
            List of SyncRun objects, most recent first
        """
        conditions = []
        params: list = []
        if account:
            conditions.append("sr.account = ?")
            params.append(account)
        if folder:
            conditions.append("sr.folder = ?")
            params.append(folder)
        if operation:
            conditions.append("sr.operation = ?")
            params.append(operation)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.extend([limit, offset])

        # LEFT JOIN with live_progress to get real-time stats for running syncs
        cur = self.conn.execute(f"""
            SELECT
                sr.id, sr.operation, sr.account, sr.folder, sr.started_at, sr.ended_at,
                sr.status, sr.error_message,
                COALESCE(lp.total_msgs, sr.total) as total,
                COALESCE(lp.pushed, sr.fetched) as fetched,
                COALESCE(lp.skipped, sr.skipped) as skipped,
                COALESCE(lp.failed, sr.failed) as failed
            FROM sync_runs sr
            LEFT JOIN live_progress lp ON sr.id = lp.run_id AND sr.status = 'running'
            {where}
            ORDER BY sr.started_at DESC
            LIMIT ? OFFSET ?
        """, params)

        return [self._row_to_sync_run(row) for row in cur]

    def count_sync_runs(
        self,
        account: str | None = None,
        folder: str | None = None,
        operation: str | None = None,
    ) -> int:
        """Count total sync runs matching filters."""
        conditions = []
        params: list = []
        if account:
            conditions.append("account = ?")
            params.append(account)
        if folder:
            conditions.append("folder = ?")
            params.append(folder)
        if operation:
            conditions.append("operation = ?")
            params.append(operation)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        cur = self.conn.execute(f"SELECT COUNT(*) FROM sync_runs {where}", params)
        return cur.fetchone()[0]

    def cleanup_stale_runs(self, max_age_minutes: int = 60) -> int:
        """Mark stale running sync runs as aborted.

        Args:
            max_age_minutes: Consider runs stale if started more than this many minutes ago

        Returns:
            Number of runs marked as aborted
        """
        cutoff = (datetime.now() - timedelta(minutes=max_age_minutes)).isoformat()
        cur = self.conn.execute("""
            UPDATE sync_runs
            SET status = 'aborted', ended_at = datetime('now'), error_message = 'Marked as stale (no completion)'
            WHERE status = 'running' AND started_at < ?
        """, (cutoff,))
        self.conn.commit()
        return cur.rowcount

    def _row_to_sync_run(self, row: sqlite3.Row) -> SyncRun:
        """Convert a database row to a SyncRun object."""
        return SyncRun(
            id=row["id"],
            operation=row["operation"],
            account=row["account"],
            folder=row["folder"],
            started_at=datetime.fromisoformat(row["started_at"]),
            ended_at=datetime.fromisoformat(row["ended_at"]) if row["ended_at"] else None,
            status=row["status"],
            total=row["total"] or 0,
            fetched=row["fetched"] or 0,
            skipped=row["skipped"] or 0,
            failed=row["failed"] or 0,
            error_message=row["error_message"],
        )

    # -------------------------------------------------------------------------
    # Live progress - real-time updates for web UI
    # -------------------------------------------------------------------------

    def update_live_progress(
        self,
        run_id: int,
        total_msgs: int,
        done_msgs: int,
        pushed: int,
        skipped: int,
        failed: int,
        rate: float,
        eta_seconds: int,
        folders: list[dict] | None = None,
        workers: list[dict] | None = None,
    ) -> None:
        """Update live progress for web UI.

        Args:
            run_id: Sync run ID
            total_msgs: Total messages to process
            done_msgs: Messages processed so far
            pushed/skipped/failed: Breakdown of results
            rate: Messages per second
            eta_seconds: Estimated time remaining
            folders: List of {name, total, done, status} dicts
            workers: List of {id, status, folder, progress, total} dicts
        """
        import json
        now = datetime.now().isoformat()
        folders_json = json.dumps(folders) if folders else None
        workers_json = json.dumps(workers) if workers else None

        self.conn.execute("""
            INSERT OR REPLACE INTO live_progress
            (run_id, total_msgs, done_msgs, pushed, skipped, failed, rate, eta_seconds,
             started_at, updated_at, folders_json, workers_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?,
                    COALESCE((SELECT started_at FROM live_progress WHERE run_id = ?), ?),
                    ?, ?, ?)
        """, (run_id, total_msgs, done_msgs, pushed, skipped, failed, rate, int(eta_seconds),
              run_id, now, now, folders_json, workers_json))
        self.conn.commit()

    def get_live_progress(self, run_id: int | None = None) -> dict | None:
        """Get live progress for a sync run (or most recent if run_id is None)."""
        import json
        if run_id:
            cur = self.conn.execute("""
                SELECT lp.*, sr.operation, sr.account, sr.folder
                FROM live_progress lp
                JOIN sync_runs sr ON lp.run_id = sr.id
                WHERE lp.run_id = ?
            """, (run_id,))
        else:
            cur = self.conn.execute("""
                SELECT lp.*, sr.operation, sr.account, sr.folder
                FROM live_progress lp
                JOIN sync_runs sr ON lp.run_id = sr.id
                ORDER BY lp.updated_at DESC LIMIT 1
            """)
        row = cur.fetchone()
        if not row:
            return None
        return {
            "run_id": row["run_id"],
            "operation": row["operation"],
            "account": row["account"],
            "folder": row["folder"],
            "total_msgs": row["total_msgs"],
            "done_msgs": row["done_msgs"],
            "pushed": row["pushed"],
            "skipped": row["skipped"],
            "failed": row["failed"],
            "rate": row["rate"],
            "eta_seconds": row["eta_seconds"],
            "started_at": row["started_at"],
            "updated_at": row["updated_at"],
            "folders": json.loads(row["folders_json"]) if row["folders_json"] else [],
            "workers": json.loads(row["workers_json"]) if row["workers_json"] else [],
        }

    def clear_live_progress(self, run_id: int) -> None:
        """Clear live progress when sync completes."""
        self.conn.execute("DELETE FROM live_progress WHERE run_id = ?", (run_id,))
        self.conn.commit()

    # -------------------------------------------------------------------------
    # Sync run messages - per-UID tracking
    # -------------------------------------------------------------------------

    def record_message(
        self,
        run_id: int,
        uid: int,
        result: str,
        path: str | None = None,
        error: str | None = None,
        content_hash: str | None = None,
        message_id: str | None = None,
    ) -> None:
        """Record a single message result in a sync run.

        Args:
            run_id: Sync run ID
            uid: Message UID
            result: 'fetched', 'skipped', or 'failed'
            path: File path for fetched messages
            error: Error message for failed messages
            content_hash: SHA256 hash of content
            message_id: Email Message-ID header
        """
        now = datetime.now().isoformat()
        self.conn.execute("""
            INSERT OR REPLACE INTO sync_run_messages
                (run_id, uid, result, path, error, content_hash, message_id, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (run_id, uid, result, path, error, content_hash, message_id, now))
        self.conn.commit()

    def get_run_messages(
        self,
        run_id: int,
        result: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[SyncRunMessage]:
        """Get messages for a sync run.

        Args:
            run_id: Sync run ID
            result: Optional result filter ('fetched', 'skipped', 'failed')
            limit: Max number to return
            offset: Number to skip (for pagination)

        Returns:
            List of SyncRunMessage objects
        """
        conditions = ["run_id = ?"]
        params: list = [run_id]
        if result:
            # 'fetched' includes 'pushed' (for unified pull/push filtering)
            if result == "fetched":
                conditions.append("result IN ('fetched', 'pushed')")
            else:
                conditions.append("result = ?")
                params.append(result)

        where = f"WHERE {' AND '.join(conditions)}"
        params.extend([limit, offset])

        cur = self.conn.execute(f"""
            SELECT run_id, uid, result, path, error, content_hash, message_id, recorded_at
            FROM sync_run_messages
            {where}
            ORDER BY recorded_at DESC, uid
            LIMIT ? OFFSET ?
        """, params)

        return [
            SyncRunMessage(
                run_id=row["run_id"],
                uid=row["uid"],
                result=row["result"],
                path=row["path"],
                error=row["error"],
                content_hash=row["content_hash"],
                message_id=row["message_id"],
                recorded_at=datetime.fromisoformat(row["recorded_at"]) if row["recorded_at"] else None,
            )
            for row in cur
        ]

    def count_run_messages(
        self,
        run_id: int,
        result: str | None = None,
    ) -> int:
        """Count messages in a sync run.

        Args:
            run_id: Sync run ID
            result: Optional result filter

        Returns:
            Count of matching messages
        """
        conditions = ["run_id = ?"]
        params: list = [run_id]
        if result:
            # 'fetched' includes 'pushed' (for unified pull/push filtering)
            if result == "fetched":
                conditions.append("result IN ('fetched', 'pushed')")
            else:
                conditions.append("result = ?")
                params.append(result)

        where = f"WHERE {' AND '.join(conditions)}"

        cur = self.conn.execute(f"""
            SELECT COUNT(*) FROM sync_run_messages {where}
        """, params)
        return cur.fetchone()[0]

    def get_pending_retries(
        self,
        account: str,
        folder: str,
    ) -> list[tuple[int, str | None]]:
        """Get UIDs that failed and haven't been successfully retried.

        Returns UIDs where the most recent sync result was 'failed'.

        Args:
            account: Account name
            folder: Folder name

        Returns:
            List of (uid, error) tuples for pending retries
        """
        cur = self.conn.execute("""
            SELECT m.uid, m.error
            FROM sync_run_messages m
            JOIN sync_runs r ON m.run_id = r.id
            WHERE r.account = ? AND r.folder = ?
              AND m.result = 'failed'
              AND NOT EXISTS (
                SELECT 1 FROM sync_run_messages m2
                JOIN sync_runs r2 ON m2.run_id = r2.id
                WHERE r2.account = r.account AND r2.folder = r.folder
                  AND m2.uid = m.uid
                  AND m2.result = 'fetched'
                  AND r2.started_at > r.started_at
              )
            ORDER BY m.uid
        """, (account, folder))
        return [(row["uid"], row["error"]) for row in cur]

    def count_pending_retries(
        self,
        account: str | None = None,
        folder: str | None = None,
    ) -> int:
        """Count UIDs pending retry.

        Args:
            account: Optional account filter
            folder: Optional folder filter

        Returns:
            Count of UIDs needing retry
        """
        conditions = ["m.result = 'failed'"]
        params: list = []

        if account:
            conditions.append("r.account = ?")
            params.append(account)
        if folder:
            conditions.append("r.folder = ?")
            params.append(folder)

        where = " AND ".join(conditions)

        cur = self.conn.execute(f"""
            SELECT COUNT(DISTINCT m.uid)
            FROM sync_run_messages m
            JOIN sync_runs r ON m.run_id = r.id
            WHERE {where}
              AND NOT EXISTS (
                SELECT 1 FROM sync_run_messages m2
                JOIN sync_runs r2 ON m2.run_id = r2.id
                WHERE r2.account = r.account AND r2.folder = r.folder
                  AND m2.uid = m.uid
                  AND m2.result = 'fetched'
                  AND r2.started_at > r.started_at
              )
        """, params)
        return cur.fetchone()[0]

    def get_activity_by_hour(
        self,
        account: str | None = None,
        folder: str | None = None,
        limit_hours: int = 24,
    ) -> list[dict]:
        """Get activity counts grouped by hour, split by operation type.

        Aggregates sync_runs data (not per-message) into hourly buckets,
        separating pull vs push operations.

        Args:
            account: Optional account filter
            folder: Optional folder filter
            limit_hours: How many hours back to include

        Returns:
            List of dicts with hour and counts split by operation type
        """
        cutoff = (datetime.now() - timedelta(hours=limit_hours)).isoformat()

        conditions = ["sr.started_at >= ?"]
        params: list = [cutoff]
        if account:
            conditions.append("sr.account = ?")
            params.append(account)
        if folder:
            conditions.append("sr.folder = ?")
            params.append(folder)

        where = f"WHERE {' AND '.join(conditions)}"

        # LEFT JOIN with live_progress to get real-time stats for running syncs
        cur = self.conn.execute(f"""
            SELECT
                strftime('%Y-%m-%d %H:00', sr.started_at) as hour,
                SUM(CASE WHEN sr.operation = 'pull' THEN COALESCE(lp.pushed, sr.fetched) ELSE 0 END) as pulled,
                SUM(CASE WHEN sr.operation = 'push' THEN COALESCE(lp.pushed, sr.fetched) ELSE 0 END) as pushed,
                SUM(CASE WHEN sr.operation = 'pull' THEN COALESCE(lp.skipped, sr.skipped) ELSE 0 END) as pull_skipped,
                SUM(CASE WHEN sr.operation = 'push' THEN COALESCE(lp.skipped, sr.skipped) ELSE 0 END) as push_skipped,
                SUM(COALESCE(lp.failed, sr.failed)) as failed
            FROM sync_runs sr
            LEFT JOIN live_progress lp ON sr.id = lp.run_id AND sr.status = 'running'
            {where}
            GROUP BY hour
            ORDER BY hour DESC
        """, params)

        return [
            {
                "hour": row["hour"],
                "pulled": row["pulled"] or 0,
                "pushed": row["pushed"] or 0,
                "pull_skipped": row["pull_skipped"] or 0,
                "push_skipped": row["push_skipped"] or 0,
                "failed": row["failed"] or 0,
            }
            for row in cur
        ]

    def get_recent_messages(
        self,
        limit: int = 20,
        account: str | None = None,
        folder: str | None = None,
    ) -> list[SyncRunMessage]:
        """Get recent messages from sync runs.

        Args:
            limit: Max messages to return
            account: Optional account filter
            folder: Optional folder filter

        Returns:
            List of SyncRunMessage
        """
        conditions = []
        params: list = []
        if account:
            conditions.append("r.account = ?")
            params.append(account)
        if folder:
            conditions.append("r.folder = ?")
            params.append(folder)

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)

        cur = self.conn.execute(f"""
            SELECT m.run_id, m.uid, m.result, m.path, m.error, m.content_hash, m.message_id
            FROM sync_run_messages m
            JOIN sync_runs r ON m.run_id = r.id
            {where}
            ORDER BY r.started_at DESC, m.uid DESC
            LIMIT ?
        """, params)

        return [
            SyncRunMessage(
                run_id=row["run_id"],
                uid=row["uid"],
                result=row["result"],
                path=row["path"],
                error=row["error"],
                content_hash=row["content_hash"],
                message_id=row["message_id"],
            )
            for row in cur
        ]

    def get_recent_sync_messages(
        self,
        limit: int = 20,
        account: str | None = None,
        folder: str | None = None,
        status: str | None = None,
    ) -> list[RecentSyncMessage]:
        """Get recent sync messages with folder context for API display.

        Args:
            limit: Max messages to return
            account: Optional account filter
            folder: Optional folder filter
            status: Optional status filter (pushed, skipped, failed)

        Returns:
            List of RecentSyncMessage with folder and timestamp
        """
        conditions = []
        params: list = []
        if account:
            conditions.append("r.account = ?")
            params.append(account)
        if folder:
            conditions.append("r.folder = ?")
            params.append(folder)
        if status:
            # Map API status names to internal result values
            result_map = {"new": "fetched", "pushed": "pushed", "skipped": "skipped", "failed": "failed"}
            conditions.append("m.result = ?")
            params.append(result_map.get(status, status))

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)

        cur = self.conn.execute(f"""
            SELECT m.uid, r.folder, m.path, r.started_at, m.result, m.error, m.message_id
            FROM sync_run_messages m
            JOIN sync_runs r ON m.run_id = r.id
            {where}
            ORDER BY r.started_at DESC, m.uid DESC
            LIMIT ?
        """, params)

        return [
            RecentSyncMessage(
                uid=row["uid"],
                folder=row["folder"],
                path=row["path"],
                synced_at=datetime.fromisoformat(row["started_at"]),
                result=row["result"],
                error=row["error"],
                message_id=row["message_id"],
            )
            for row in cur
        ]


    def get_folders_with_activity(
        self,
        account: str | None = None,
    ) -> list[tuple[str, str, int]]:
        """Get list of folders that have sync activity.

        Returns:
            List of (account, folder, message_count) tuples, sorted by count descending
        """
        if account:
            cur = self.conn.execute("""
                SELECT r.account, r.folder, COUNT(*) as cnt
                FROM sync_run_messages m
                JOIN sync_runs r ON m.run_id = r.id
                WHERE r.account = ?
                GROUP BY r.account, r.folder
                ORDER BY cnt DESC
            """, (account,))
        else:
            cur = self.conn.execute("""
                SELECT r.account, r.folder, COUNT(*) as cnt
                FROM sync_run_messages m
                JOIN sync_runs r ON m.run_id = r.id
                GROUP BY r.account, r.folder
                ORDER BY cnt DESC
            """)
        return [(row["account"], row["folder"], row["cnt"]) for row in cur]

    # -------------------------------------------------------------------------
    # Pushed IDs - canonical tracking of what's been pushed where
    # -------------------------------------------------------------------------

    def mark_pushed(
        self,
        message_id: str,
        dest_account: str,
        dest_folder: str,
    ) -> None:
        """Mark a message as pushed to a destination.

        Args:
            message_id: Email Message-ID header
            dest_account: Destination account name
            dest_folder: Destination folder name
        """
        now = datetime.now().isoformat()
        self.conn.execute("""
            INSERT OR REPLACE INTO pushed_ids (message_id, dest_account, dest_folder, pushed_at)
            VALUES (?, ?, ?, ?)
        """, (message_id, dest_account, dest_folder, now))
        self.conn.commit()

    def is_pushed(
        self,
        message_id: str,
        dest_account: str,
        dest_folder: str | None = None,
    ) -> bool:
        """Check if a message has been pushed to a destination.

        Args:
            message_id: Email Message-ID header
            dest_account: Destination account name
            dest_folder: Optional folder filter (if None, checks any folder)

        Returns:
            True if message has been pushed
        """
        if dest_folder:
            cur = self.conn.execute("""
                SELECT 1 FROM pushed_ids
                WHERE message_id = ? AND dest_account = ? AND dest_folder = ?
            """, (message_id, dest_account, dest_folder))
        else:
            cur = self.conn.execute("""
                SELECT 1 FROM pushed_ids
                WHERE message_id = ? AND dest_account = ?
            """, (message_id, dest_account))
        return cur.fetchone() is not None

    def get_pushed_ids(
        self,
        dest_account: str,
        dest_folder: str | None = None,
    ) -> set[str]:
        """Get all pushed Message-IDs for a destination.

        Args:
            dest_account: Destination account name
            dest_folder: Optional folder filter

        Returns:
            Set of Message-IDs
        """
        if dest_folder:
            cur = self.conn.execute("""
                SELECT message_id FROM pushed_ids
                WHERE dest_account = ? AND dest_folder = ?
            """, (dest_account, dest_folder))
        else:
            cur = self.conn.execute("""
                SELECT message_id FROM pushed_ids
                WHERE dest_account = ?
            """, (dest_account,))
        return {row["message_id"] for row in cur}

    def count_pushed(
        self,
        dest_account: str,
        dest_folder: str | None = None,
    ) -> int:
        """Count pushed messages for a destination.

        Args:
            dest_account: Destination account name
            dest_folder: Optional folder filter

        Returns:
            Count of pushed messages
        """
        if dest_folder:
            cur = self.conn.execute("""
                SELECT COUNT(*) FROM pushed_ids
                WHERE dest_account = ? AND dest_folder = ?
            """, (dest_account, dest_folder))
        else:
            cur = self.conn.execute("""
                SELECT COUNT(*) FROM pushed_ids
                WHERE dest_account = ?
            """, (dest_account,))
        return cur.fetchone()[0]

    def clear_pushed(
        self,
        dest_account: str,
        dest_folder: str | None = None,
    ) -> int:
        """Clear pushed tracking for a destination.

        Args:
            dest_account: Destination account name
            dest_folder: Optional folder filter (if None, clears all folders)

        Returns:
            Number of records deleted
        """
        if dest_folder:
            cur = self.conn.execute("""
                DELETE FROM pushed_ids
                WHERE dest_account = ? AND dest_folder = ?
            """, (dest_account, dest_folder))
        else:
            cur = self.conn.execute("""
                DELETE FROM pushed_ids
                WHERE dest_account = ?
            """, (dest_account,))
        self.conn.commit()
        return cur.rowcount

    def migrate_pushed_txt(self, root: Path) -> dict[str, int]:
        """Migrate pushed/*.txt files to database.

        Args:
            root: Project root directory

        Returns:
            Dict of {account: count} for migrated entries
        """
        pushed_dir = root / ".eml" / "pushed"
        if not pushed_dir.exists():
            return {}

        migrated = {}
        for txt_file in pushed_dir.glob("*.txt"):
            account = txt_file.stem  # e.g., "g" from "g.txt"
            count = 0
            with open(txt_file) as f:
                for line in f:
                    message_id = line.strip()
                    if message_id:
                        # Use INBOX as default folder for legacy data
                        self.conn.execute("""
                            INSERT OR IGNORE INTO pushed_ids
                                (message_id, dest_account, dest_folder, pushed_at)
                            VALUES (?, ?, 'INBOX', datetime('now'))
                        """, (message_id, account))
                        count += 1
            self.conn.commit()
            migrated[account] = count

            # Rename txt file to .migrated
            txt_file.rename(txt_file.with_suffix(".txt.migrated"))

        return migrated


def get_syncs_db(root: Path | None = None) -> SyncsDB:
    """Get SyncsDB instance for the current project.

    Args:
        root: Project root (auto-detected if None)

    Returns:
        SyncsDB instance (not yet connected - use as context manager)
    """
    from .config import get_eml_root
    root = root or get_eml_root()
    return SyncsDB(root / ".eml")
