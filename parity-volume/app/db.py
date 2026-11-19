"""SQLite metadata store.

A single guarded connection is shared between request handlers and the
background rebuild thread.  SQLite runs in WAL mode; an application-level
re-entrant lock additionally serialises multi-statement transactions so the
state machine (upload / rebuild / disk transitions) cannot interleave.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    size         INTEGER NOT NULL,
    chunk_size   INTEGER NOT NULL,
    stripe_count INTEGER NOT NULL,
    sha256       TEXT,
    status       TEXT NOT NULL CHECK (status IN ('uploading', 'confirmed')),
    created_at   REAL NOT NULL,
    confirmed_at REAL,
    deleted_at   REAL
);

CREATE TABLE IF NOT EXISTS stripes (
    file_id      TEXT NOT NULL,
    stripe_index INTEGER NOT NULL,
    length       INTEGER NOT NULL,
    d0_disk      INTEGER NOT NULL,
    d1_disk      INTEGER NOT NULL,
    p_disk       INTEGER NOT NULL,
    healthy      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (file_id, stripe_index),
    FOREIGN KEY (file_id) REFERENCES files(id)
);

CREATE TABLE IF NOT EXISTS blocks (
    file_id      TEXT NOT NULL,
    stripe_index INTEGER NOT NULL,
    role         TEXT NOT NULL CHECK (role IN ('d0', 'd1', 'p')),
    disk_index   INTEGER NOT NULL,
    relpath      TEXT NOT NULL,
    sha256       TEXT,
    PRIMARY KEY (file_id, stripe_index, role),
    FOREIGN KEY (file_id, stripe_index)
        REFERENCES stripes(file_id, stripe_index)
);

CREATE TABLE IF NOT EXISTS disks (
    disk_index  INTEGER PRIMARY KEY,
    state       TEXT NOT NULL CHECK (state IN ('online', 'offline', 'rebuilding')),
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS rebuild_jobs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    disk_index    INTEGER NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('running', 'done', 'failed')),
    stripes_total INTEGER NOT NULL DEFAULT 0,
    stripes_done  INTEGER NOT NULL DEFAULT 0,
    bytes_done    INTEGER NOT NULL DEFAULT 0,
    error         TEXT,
    started_at    REAL NOT NULL,
    finished_at   REAL
);

-- A snapshot pins the set of files confirmed at creation time.  Rows in
-- snapshot_items keep their own copy of the file metadata (name/size/hash)
-- so browsing a snapshot never needs the mutable files row to still exist.
CREATE TABLE IF NOT EXISTS snapshots (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    created_at  REAL NOT NULL,
    file_count  INTEGER NOT NULL,
    total_bytes INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_items (
    snapshot_id  TEXT NOT NULL,
    file_id      TEXT NOT NULL,
    name         TEXT NOT NULL,
    size         INTEGER NOT NULL,
    chunk_size   INTEGER NOT NULL,
    stripe_count INTEGER NOT NULL,
    sha256       TEXT,
    created_at   REAL NOT NULL,
    confirmed_at REAL,
    PRIMARY KEY (snapshot_id, file_id),
    FOREIGN KEY (snapshot_id) REFERENCES snapshots(id)
);

CREATE INDEX IF NOT EXISTS idx_snapshot_items_file
    ON snapshot_items(file_id);
"""


class Database:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        existed = Path(self.path).exists()
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=10000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        with self._lock, self.conn:
            self.conn.executescript(SCHEMA)
            self._migrate()
            now = time.time()
            for i in range(3):
                self.conn.execute(
                    "INSERT OR IGNORE INTO disks(disk_index, state, updated_at) "
                    "VALUES (?, 'online', ?)",
                    (i, now),
                )
        # True only when this process created the database file itself.
        self.is_fresh = not existed

    def _migrate(self) -> None:
        """Bring databases created by older releases up to the current schema."""
        columns = {
            row["name"]
            for row in self.conn.execute("PRAGMA table_info(files)").fetchall()
        }
        if "deleted_at" not in columns:
            self.conn.execute("ALTER TABLE files ADD COLUMN deleted_at REAL")

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    # -- disks -----------------------------------------------------------
    def disk_states(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT disk_index, state, updated_at FROM disks ORDER BY disk_index"
            ).fetchall()
        return [dict(r) for r in rows]

    def disk_state(self, disk_index: int) -> str:
        with self._lock:
            row = self.conn.execute(
                "SELECT state FROM disks WHERE disk_index=?", (disk_index,)
            ).fetchone()
        if row is None:
            raise ValueError(f"unknown disk {disk_index}")
        return row["state"]

    def set_disk_state(self, disk_index: int, state: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE disks SET state=?, updated_at=? WHERE disk_index=?",
                (state, time.time(), disk_index),
            )

    def offline_disk_indexes(self) -> list[int]:
        return [d["disk_index"] for d in self.disk_states() if d["state"] == "offline"]

    # -- files -----------------------------------------------------------
    def create_file(self, meta: dict[str, Any]) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO files(id, name, size, chunk_size, stripe_count, "
                "sha256, status, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    meta["id"],
                    meta["name"],
                    meta["size"],
                    meta["chunk_size"],
                    meta["stripe_count"],
                    meta.get("sha256"),
                    "uploading",
                    time.time(),
                ),
            )

    def confirm_file(self, file_id: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE files SET status='confirmed', confirmed_at=? WHERE id=?",
                (time.time(), file_id),
            )

    def get_file(self, file_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM files WHERE id=?", (file_id,)
            ).fetchone()
        return dict(row) if row else None

    def list_files(self, only_confirmed: bool = True) -> list[dict[str, Any]]:
        sql = "SELECT * FROM files"
        if only_confirmed:
            sql += " WHERE status='confirmed' AND deleted_at IS NULL"
        sql += " ORDER BY created_at DESC"
        with self._lock:
            rows = self.conn.execute(sql).fetchall()
        return [dict(r) for r in rows]

    def uploading_files(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM files WHERE status='uploading'"
            ).fetchall()
        return [dict(r) for r in rows]

    def tombstone_file(self, file_id: str) -> None:
        """Hide a file from the live listing but keep its blocks/metadata.

        Rows are only physically removed once no snapshot references them.
        """
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE files SET deleted_at=? WHERE id=?",
                (time.time(), file_id),
            )

    def delete_file_rows(self, file_id: str) -> None:
        """Permanently remove all metadata rows for a file."""
        with self._lock, self.conn:
            self.conn.execute("DELETE FROM blocks WHERE file_id=?", (file_id,))
            self.conn.execute("DELETE FROM stripes WHERE file_id=?", (file_id,))
            self.conn.execute("DELETE FROM files WHERE id=?", (file_id,))

    def file_refcount(self, file_id: str) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM snapshot_items WHERE file_id=?",
                (file_id,),
            ).fetchone()
        return int(row["c"])

    def tombstoned_unreferenced(self) -> list[str]:
        """Deleted files whose blocks are no longer pinned by any snapshot."""
        with self._lock:
            rows = self.conn.execute(
                "SELECT f.id FROM files f WHERE f.deleted_at IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM snapshot_items s "
                "                WHERE s.file_id = f.id)"
            ).fetchall()
        return [r["id"] for r in rows]

    # -- snapshots -------------------------------------------------------
    def create_snapshot(self, snapshot_id: str, name: str) -> dict[str, Any]:
        """Atomically pin every file confirmed at this instant.

        The whole capture runs in one guarded transaction, so an upload that
        is being confirmed concurrently is either completely in the snapshot
        or completely absent; a file confirmed after this transaction commits
        is not included.

        The snapshot references the existing file/stripe/block rows.  Those
        rows are never removed while a snapshot item references them, so the
        original bytes stay readable after the live file is deleted.
        Returns the new snapshot metadata.
        """
        now = time.time()
        with self._lock, self.conn:
            # Only fully committed, fully striated files are eligible.  The
            # sub-selects run inside the same transaction, so a file being
            # confirmed concurrently is either complete and included or not
            # yet confirmed and excluded.  A confirmed but incomplete file
            # (corrupt metadata) is excluded rather than surfaced as a
            # snapshot that could not be downloaded.
            rows = self.conn.execute(
                "SELECT f.* FROM files f WHERE f.status='confirmed' "
                "AND f.deleted_at IS NULL "
                "AND (SELECT COUNT(*) FROM stripes st WHERE st.file_id = f.id "
                "     AND st.healthy=1) = f.stripe_count "
                "AND (SELECT COUNT(*) FROM blocks b WHERE b.file_id = f.id) "
                "    = 3 * f.stripe_count "
                "ORDER BY f.created_at, f.id"
            ).fetchall()
            files = [dict(r) for r in rows]
            total = sum(f["size"] for f in files)
            self.conn.execute(
                "INSERT INTO snapshots(id, name, created_at, file_count, total_bytes) "
                "VALUES (?,?,?,?,?)",
                (snapshot_id, name, now, len(files), total),
            )
            for f in files:
                self.conn.execute(
                    "INSERT INTO snapshot_items(snapshot_id, file_id, name, size, "
                    "chunk_size, stripe_count, sha256, created_at, confirmed_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        snapshot_id,
                        f["id"],
                        f["name"],
                        f["size"],
                        f["chunk_size"],
                        f["stripe_count"],
                        f["sha256"],
                        f["created_at"],
                        f["confirmed_at"],
                    ),
                )
        return self.get_snapshot(snapshot_id)  # type: ignore[return-value]

    def get_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM snapshots WHERE id=?", (snapshot_id,)
            ).fetchone()
        return dict(row) if row else None

    def list_snapshots(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM snapshots ORDER BY created_at DESC, id"
            ).fetchall()
        return [dict(r) for r in rows]

    def snapshot_items(self, snapshot_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM snapshot_items WHERE snapshot_id=? "
                "ORDER BY name, file_id",
                (snapshot_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_snapshot_item(self, snapshot_id: str,
                          file_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM snapshot_items WHERE snapshot_id=? AND file_id=?",
                (snapshot_id, file_id),
            ).fetchone()
        return dict(row) if row else None

    def delete_snapshot(self, snapshot_id: str) -> list[str] | None:
        """Delete a snapshot atomically; return files now free to reclaim.

        Returns ``None`` if the snapshot does not exist.  Items are removed
        before the snapshot row to satisfy the foreign key.
        """
        with self._lock, self.conn:
            exists = self.conn.execute(
                "SELECT 1 FROM snapshots WHERE id=?", (snapshot_id,)
            ).fetchone()
            if exists is None:
                return None
            self.conn.execute(
                "DELETE FROM snapshot_items WHERE snapshot_id=?", (snapshot_id,)
            )
            self.conn.execute(
                "DELETE FROM snapshots WHERE id=?", (snapshot_id,)
            )
            rows = self.conn.execute(
                "SELECT f.id FROM files f WHERE f.deleted_at IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM snapshot_items s "
                "                WHERE s.file_id = f.id)"
            ).fetchall()
        return [r["id"] for r in rows]

    # -- stripes & blocks ------------------------------------------------
    def insert_stripe(self, stripe: dict[str, Any], healthy: bool) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO stripes(file_id, stripe_index, length, d0_disk, "
                "d1_disk, p_disk, healthy) VALUES (?,?,?,?,?,?,?)",
                (
                    stripe["file_id"],
                    stripe["stripe_index"],
                    stripe["length"],
                    stripe["d0_disk"],
                    stripe["d1_disk"],
                    stripe["p_disk"],
                    1 if healthy else 0,
                ),
            )

    def set_stripe_healthy(self, file_id: str, stripe_index: int, healthy: bool) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE stripes SET healthy=? WHERE file_id=? AND stripe_index=?",
                (1 if healthy else 0, file_id, stripe_index),
            )

    def get_stripe(self, file_id: str, stripe_index: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM stripes WHERE file_id=? AND stripe_index=?",
                (file_id, stripe_index),
            ).fetchone()
        return dict(row) if row else None

    def get_stripes(self, file_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM stripes WHERE file_id=? ORDER BY stripe_index",
                (file_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def insert_block(self, block: dict[str, Any]) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO blocks(file_id, stripe_index, role, disk_index, "
                "relpath, sha256) VALUES (?,?,?,?,?,?)",
                (
                    block["file_id"],
                    block["stripe_index"],
                    block["role"],
                    block["disk_index"],
                    block["relpath"],
                    block.get("sha256"),
                ),
            )

    def get_blocks(self, file_id: str, stripe_index: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM blocks WHERE file_id=? AND stripe_index=?",
                (file_id, stripe_index),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_block(self, file_id: str, stripe_index: int, role: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM blocks WHERE file_id=? AND stripe_index=? AND role=?",
                (file_id, stripe_index, role),
            ).fetchone()
        return dict(row) if row else None

    def healthy_stripes_on_disk(self, disk_index: int) -> list[dict[str, Any]]:
        """All healthy stripes that place a block on ``disk_index``.

        Stripes whose file has been deleted and is no longer pinned by any
        snapshot are excluded: their blocks may be physically reclaimed at
        any time, and a rebuild has no reason to reproduce them.
        """
        with self._lock:
            rows = self.conn.execute(
                "SELECT s.* FROM stripes s JOIN files f ON f.id = s.file_id "
                "WHERE s.healthy=1 AND "
                "(s.d0_disk=? OR s.d1_disk=? OR s.p_disk=?) "
                "AND NOT (f.deleted_at IS NOT NULL AND NOT EXISTS ("
                "  SELECT 1 FROM snapshot_items si WHERE si.file_id = f.id)) "
                "ORDER BY s.file_id, s.stripe_index",
                (disk_index, disk_index, disk_index),
            ).fetchall()
        return [dict(r) for r in rows]

    def count_healthy_stripes_on_disk(self, disk_index: int) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM stripes s "
                "JOIN files f ON f.id = s.file_id "
                "WHERE s.healthy=1 AND "
                "(s.d0_disk=? OR s.d1_disk=? OR s.p_disk=?) "
                "AND NOT (f.deleted_at IS NOT NULL AND NOT EXISTS ("
                "  SELECT 1 FROM snapshot_items si WHERE si.file_id = f.id))",
                (disk_index, disk_index, disk_index),
            ).fetchone()
        return row["c"]

    # -- rebuild jobs ----------------------------------------------------
    def create_rebuild_job(self, disk_index: int, stripes_total: int) -> int:
        with self._lock, self.conn:
            cur = self.conn.execute(
                "INSERT INTO rebuild_jobs(disk_index, state, stripes_total, "
                "stripes_done, bytes_done, started_at) VALUES (?, 'running', ?, 0, 0, ?)",
                (disk_index, stripes_total, time.time()),
            )
            return int(cur.lastrowid)

    def rebuild_progress(self, job_id: int, done: int, bytes_done: int,
                         total: int | None = None) -> None:
        with self._lock, self.conn:
            if total is None:
                self.conn.execute(
                    "UPDATE rebuild_jobs SET stripes_done=?, bytes_done=? WHERE id=?",
                    (done, bytes_done, job_id),
                )
            else:
                self.conn.execute(
                    "UPDATE rebuild_jobs SET stripes_done=?, bytes_done=?, "
                    "stripes_total=? WHERE id=?",
                    (done, bytes_done, total, job_id),
                )

    def finish_rebuild_job(self, job_id: int, state: str, error: str | None) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "UPDATE rebuild_jobs SET state=?, error=?, finished_at=? WHERE id=?",
                (state, error, time.time(), job_id),
            )

    def running_rebuild_job(self) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM rebuild_jobs WHERE state='running' ORDER BY id DESC LIMIT 1"
            ).fetchone()
        return dict(row) if row else None

    def last_rebuild_job(self) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM rebuild_jobs ORDER BY id DESC LIMIT 1"
            ).fetchone()
        return dict(row) if row else None
