"""Persistent index for .eml files."""

import email
import email.header
import email.utils
import io
import os
import re
import sqlite3
import subprocess
import sys
import zipfile
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterator


from .files import is_eml_path, iter_eml_files
from .layouts.path_template import content_hash


# Default parallelism: use all CPUs but leave one free
DEFAULT_WORKERS = max(1, (os.cpu_count() or 4) - 1)

INDEX_DB = "index.db"


def _parse_eml_file(args: tuple[Path, Path]) -> dict | None:
    """Parse a single .eml file and extract indexable data.

    This is a module-level function so it can be pickled for multiprocessing.

    Args:
        args: (file_path, root_path) tuple

    Returns:
        Dict with extracted data, or None if parsing failed
    """
    path, root = args
    try:
        stat = path.stat()
        raw = path.read_bytes()
        msg = email.message_from_bytes(raw)
    except Exception:
        return None

    rel_path = str(path.relative_to(root))
    sha = content_hash(raw)
    message_id = msg.get("Message-ID", "").strip() or None

    # Parse date
    date = None
    date_str = msg.get("Date", "")
    if date_str:
        try:
            date = email.utils.parsedate_to_datetime(date_str)
        except Exception:
            pass

    # Threading headers
    in_reply_to = msg.get("In-Reply-To", "").strip() or None
    references = msg.get("References", "").strip() or None

    # Decode MIME-encoded headers
    subject = _decode_header_value(msg.get("Subject", ""))
    from_addr = _decode_header_value(msg.get("From", ""))
    to_addr = _decode_header_value(msg.get("To", ""))
    cc_addr = _decode_header_value(msg.get("Cc", ""))

    # Compute thread_id
    thread_id = _compute_thread_id_static(message_id, in_reply_to, references)
    thread_slug = _compute_thread_slug_static(subject, thread_id)

    # Extract body text
    body_text = _extract_body_text_static(msg)

    # Extract attachments
    attachment_names, attachment_text = _extract_attachments_static(msg)

    return {
        "path": rel_path,
        "content_hash": sha,
        "message_id": message_id,
        "date": date,
        "from_addr": from_addr,
        "to_addr": to_addr,
        "cc_addr": cc_addr,
        "subject": subject,
        "in_reply_to": in_reply_to,
        "references": references,
        "thread_id": thread_id,
        "thread_slug": thread_slug,
        "body_text": body_text,
        "attachment_names": attachment_names,
        "attachment_text": attachment_text,
        "size": stat.st_size,
        "mtime": stat.st_mtime,
    }


def _decode_header_value(value: str | None) -> str:
    """Decode MIME-encoded header value."""
    if not value:
        return ""
    if hasattr(value, '__class__') and value.__class__.__name__ == 'Header':
        value = str(value)
    try:
        decoded_parts = email.header.decode_header(value)
        result = ""
        for part, charset in decoded_parts:
            if isinstance(part, bytes):
                result += part.decode(charset or 'utf-8', errors='replace')
            else:
                result += part
        return result
    except Exception:
        return str(value)


def _compute_thread_id_static(
    message_id: str | None,
    in_reply_to: str | None,
    references: str | None,
) -> str | None:
    """Compute thread_id from message threading headers."""
    if references:
        refs = references.split()
        if refs:
            return refs[0].strip("<>")
    if in_reply_to:
        return in_reply_to.strip("<>")
    if message_id:
        return message_id.strip("<>")
    return None


def _compute_thread_slug_static(subject: str, thread_id: str | None) -> str | None:
    """Compute URL-friendly thread slug from subject."""
    import hashlib
    if not subject:
        return None
    clean = re.sub(r'^(Re|Fwd|Fw):\s*', '', subject, flags=re.IGNORECASE).strip()
    if not clean:
        clean = subject
    slug = re.sub(r'[^a-zA-Z0-9]+', '-', clean.lower()).strip('-')[:50]
    if thread_id:
        hash_suffix = hashlib.sha256(thread_id.encode()).hexdigest()[:8]
        slug = f"{slug}-{hash_suffix}"
    return slug or None


def _extract_body_text_static(msg) -> str | None:
    """Extract plain text body from email."""
    body = ""
    if msg.is_multipart():
        for part in msg.walk():
            ct = part.get_content_type()
            if ct == "text/plain":
                try:
                    payload = part.get_payload(decode=True)
                    if payload:
                        charset = part.get_content_charset() or 'utf-8'
                        try:
                            body += payload.decode(charset, errors='replace')
                        except Exception:
                            body += payload.decode('utf-8', errors='replace')
                except Exception:
                    pass
    else:
        ct = msg.get_content_type()
        if ct == "text/plain":
            try:
                payload = msg.get_payload(decode=True)
                if payload:
                    charset = msg.get_content_charset() or 'utf-8'
                    body = payload.decode(charset, errors='replace')
            except Exception:
                pass
    return body[:100000] if body else None


def _extract_attachments_static(msg) -> tuple[str | None, str | None]:
    """Extract attachment filenames and text content."""
    names = []
    texts = []

    for part in msg.walk():
        content_disposition = part.get("Content-Disposition", "")
        if "attachment" not in content_disposition:
            if part.get_content_maintype() in ("text", "multipart"):
                continue
            if not part.get_filename():
                continue

        filename = part.get_filename()
        if filename:
            filename = _decode_header_value(filename)
            names.append(filename)

        payload = part.get_payload(decode=True)
        if not payload:
            continue

        content_type = part.get_content_type().lower()
        text = None

        if content_type == "application/pdf":
            text = _extract_pdf_text_static(payload)
        elif content_type in (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ):
            text = _extract_ooxml_text_static(payload, content_type)

        if text:
            texts.append(text)

    attachment_names = ", ".join(names) if names else None
    attachment_text = "\n\n".join(texts) if texts else None
    return attachment_names, attachment_text


_warned_no_pdf = False


def pdf_text(data: bytes, max_pages: int = 10) -> str | None:
    """Text of a PDF's first pages (capped for FTS), via PyMuPDF: the `attachments` extra. Without it, PDFs' text isn't
    indexed (warned once)."""
    global _warned_no_pdf
    try:
        import fitz  # PyMuPDF
    except ImportError:
        if not _warned_no_pdf:
            _warned_no_pdf = True
            print("eml: PDF attachments' text isn't indexed; install eml-cli[attachments] for it", file=sys.stderr)
        return None
    try:
        doc = fitz.open(stream=data, filetype="pdf")
        text_parts = []
        for i, page in enumerate(doc):
            if i >= max_pages:
                break
            text_parts.append(page.get_text())
        doc.close()
        text = "\n".join(text_parts).strip()
        return text[:50000] if text else None
    except Exception:
        return None


def _extract_pdf_text_static(data: bytes, max_pages: int = 10) -> str | None:
    """Extract text from PDF."""
    return pdf_text(data, max_pages)


def _extract_ooxml_text_static(data: bytes, content_type: str) -> str | None:
    """Extract text from Office Open XML files."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))

        if "wordprocessingml" in content_type:
            if "word/document.xml" in zf.namelist():
                xml = zf.read("word/document.xml").decode("utf-8", errors="replace")
                text = re.sub(r'<[^>]+>', ' ', xml)
                text = re.sub(r'\s+', ' ', text).strip()
                zf.close()
                return text[:50000] if text else None

        elif "spreadsheetml" in content_type:
            if "xl/sharedStrings.xml" in zf.namelist():
                xml = zf.read("xl/sharedStrings.xml").decode("utf-8", errors="replace")
                text = re.sub(r'<[^>]+>', ' ', xml)
                text = re.sub(r'\s+', ' ', text).strip()
                zf.close()
                return text[:50000] if text else None

        elif "presentationml" in content_type:
            texts = []
            for name in sorted(zf.namelist()):
                if name.startswith("ppt/slides/slide") and name.endswith(".xml"):
                    xml = zf.read(name).decode("utf-8", errors="replace")
                    text = re.sub(r'<[^>]+>', ' ', xml)
                    text = re.sub(r'\s+', ' ', text).strip()
                    texts.append(text)
                    if len(texts) >= 20:
                        break
            zf.close()
            combined = "\n".join(texts)
            return combined[:50000] if combined else None

        zf.close()
        return None
    except Exception:
        return None


@dataclass
class IndexedFile:
    """An indexed .eml file."""
    id: int
    path: str  # relative to repo root
    content_hash: str
    message_id: str | None
    date: datetime | None
    from_addr: str
    to_addr: str
    cc_addr: str
    subject: str
    in_reply_to: str | None
    references: str | None
    thread_id: str | None
    thread_slug: str | None
    body_text: str | None
    attachment_names: str | None  # comma-separated filenames
    attachment_text: str | None  # extracted text from PDFs/Office docs
    size: int
    mtime: float
    indexed_at: datetime


class FileIndex:
    """Persistent SQLite index for .eml files.

    Provides O(1) lookups by message_id or content_hash instead of
    scanning all files on each operation.
    """

    def __init__(self, eml_dir: Path):
        """Initialize index.

        Args:
            eml_dir: Path to .eml directory (e.g., /path/to/project/.eml)
        """
        self._eml_dir = eml_dir
        self._root = eml_dir.parent
        self._db_path = eml_dir / INDEX_DB
        self._conn: sqlite3.Connection | None = None

    @property
    def db_path(self) -> Path:
        return self._db_path

    @property
    def root(self) -> Path:
        return self._root

    def connect(self, check_same_thread: bool = True) -> None:
        """Open database connection and create schema if needed.

        Args:
            check_same_thread: If False, allows connection to be used across threads
                (caller must ensure thread-safety via locking).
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
            raise RuntimeError("Not connected")
        return self._conn

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *args):
        self.disconnect()

    def _create_schema(self) -> None:
        """Create database schema."""
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY,
                path TEXT UNIQUE NOT NULL,
                content_hash TEXT NOT NULL,
                message_id TEXT,
                date TEXT,
                from_addr TEXT,
                to_addr TEXT,
                cc_addr TEXT,
                subject TEXT,
                in_reply_to TEXT,
                references_ TEXT,
                thread_id TEXT,
                thread_slug TEXT,
                body_text TEXT,
                attachment_names TEXT,
                attachment_text TEXT,
                size INTEGER,
                mtime REAL,
                indexed_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE INDEX IF NOT EXISTS idx_files_message_id ON files(message_id);
            CREATE INDEX IF NOT EXISTS idx_files_content_hash ON files(content_hash);
            CREATE INDEX IF NOT EXISTS idx_files_date ON files(date);
            CREATE INDEX IF NOT EXISTS idx_files_from ON files(from_addr);
            CREATE INDEX IF NOT EXISTS idx_files_in_reply_to ON files(in_reply_to);
            CREATE INDEX IF NOT EXISTS idx_files_thread_id ON files(thread_id);
            CREATE INDEX IF NOT EXISTS idx_files_thread_slug ON files(thread_slug);

            CREATE TABLE IF NOT EXISTS index_meta (
                key TEXT PRIMARY KEY,
                value TEXT
            );
        """)
        self.conn.commit()
        self._migrate_schema()
        self._create_fts()

    def _migrate_schema(self) -> None:
        """Add new columns to existing tables if they don't exist."""
        # Get existing columns
        cur = self.conn.execute("PRAGMA table_info(files)")
        existing = {row["name"] for row in cur.fetchall()}

        # Add missing columns
        new_columns = [
            ("attachment_names", "TEXT"),
            ("attachment_text", "TEXT"),
        ]
        for col, typ in new_columns:
            if col not in existing:
                self.conn.execute(f"ALTER TABLE files ADD COLUMN {col} {typ}")
        self.conn.commit()

    def _drop_fts(self) -> None:
        """Drop the FTS table and the triggers that keep it in sync."""
        self.conn.executescript("""
            DROP TRIGGER IF EXISTS files_ai;
            DROP TRIGGER IF EXISTS files_ad;
            DROP TRIGGER IF EXISTS files_au;
            DROP TABLE IF EXISTS files_fts;
        """)

    def _create_fts(self) -> None:
        """Create FTS5 virtual table for full-text search."""
        # Check if FTS table exists and has correct schema
        cur = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='files_fts'"
        )
        if cur.fetchone():
            # Check if it has the new columns by checking the SQL
            cur = self.conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='files_fts'"
            )
            sql = cur.fetchone()["sql"] or ""
            if "attachment_names" in sql and "attachment_text" in sql:
                return  # Already has new columns
            self._drop_fts()

        self.conn.executescript("""
            CREATE VIRTUAL TABLE files_fts USING fts5(
                message_id,
                subject,
                body_text,
                from_addr,
                to_addr,
                attachment_names,
                attachment_text,
                content='files',
                content_rowid='id'
            );

            -- Triggers to keep FTS in sync
            CREATE TRIGGER IF NOT EXISTS files_ai AFTER INSERT ON files BEGIN
                INSERT INTO files_fts(rowid, message_id, subject, body_text, from_addr, to_addr, attachment_names, attachment_text)
                VALUES (new.id, new.message_id, new.subject, new.body_text, new.from_addr, new.to_addr, new.attachment_names, new.attachment_text);
            END;

            CREATE TRIGGER IF NOT EXISTS files_ad AFTER DELETE ON files BEGIN
                INSERT INTO files_fts(files_fts, rowid, message_id, subject, body_text, from_addr, to_addr, attachment_names, attachment_text)
                VALUES ('delete', old.id, old.message_id, old.subject, old.body_text, old.from_addr, old.to_addr, old.attachment_names, old.attachment_text);
            END;

            CREATE TRIGGER IF NOT EXISTS files_au AFTER UPDATE ON files BEGIN
                INSERT INTO files_fts(files_fts, rowid, message_id, subject, body_text, from_addr, to_addr, attachment_names, attachment_text)
                VALUES ('delete', old.id, old.message_id, old.subject, old.body_text, old.from_addr, old.to_addr, old.attachment_names, old.attachment_text);
                INSERT INTO files_fts(rowid, message_id, subject, body_text, from_addr, to_addr, attachment_names, attachment_text)
                VALUES (new.id, new.message_id, new.subject, new.body_text, new.from_addr, new.to_addr, new.attachment_names, new.attachment_text);
            END;
        """)
        self.conn.commit()
        # A table created over existing files (first FTS, or one replaced above for new columns) starts empty.
        if self.conn.execute("SELECT EXISTS (SELECT 1 FROM files)").fetchone()[0]:
            self.rebuild_fts()

    def get_meta(self, key: str) -> str | None:
        """Get metadata value."""
        cur = self.conn.execute(
            "SELECT value FROM index_meta WHERE key = ?", (key,)
        )
        row = cur.fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        """Set metadata value."""
        self.conn.execute(
            "INSERT OR REPLACE INTO index_meta (key, value) VALUES (?, ?)",
            (key, value)
        )
        self.conn.commit()

    def get_git_head(self) -> str | None:
        """Get current git HEAD sha."""
        try:
            result = subprocess.run(
                ["git", "-C", str(self._root), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                check=True,
            )
            return result.stdout.strip()
        except (subprocess.CalledProcessError, FileNotFoundError):
            return None

    def get_indexed_sha(self) -> str | None:
        """Get git sha the index was built at."""
        return self.get_meta("git_sha")

    def is_stale(self) -> bool:
        """Check if index may be stale (HEAD changed since indexing)."""
        indexed_sha = self.get_indexed_sha()
        if not indexed_sha:
            return True
        head_sha = self.get_git_head()
        return indexed_sha != head_sha

    def file_count(self) -> int:
        """Get number of indexed files."""
        cur = self.conn.execute("SELECT COUNT(*) FROM files")
        return cur.fetchone()[0]

    def has_message_id(self, message_id: str) -> bool:
        """Check if a message_id exists in the index."""
        cur = self.conn.execute(
            "SELECT 1 FROM files WHERE message_id = ?", (message_id,)
        )
        return cur.fetchone() is not None

    def has_content_hash(self, sha: str) -> bool:
        """Check if a content hash exists in the index."""
        cur = self.conn.execute(
            "SELECT 1 FROM files WHERE content_hash = ?", (sha,)
        )
        return cur.fetchone() is not None

    def get_by_message_id(self, message_id: str) -> IndexedFile | None:
        """Get file by message_id."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE message_id = ?", (message_id,)
        )
        row = cur.fetchone()
        return self._row_to_file(row) if row else None

    def get_by_content_hash(self, sha: str) -> IndexedFile | None:
        """Get file by content hash."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE content_hash = ?", (sha,)
        )
        row = cur.fetchone()
        return self._row_to_file(row) if row else None

    def get_by_path(self, path: str) -> IndexedFile | None:
        """Get file by path."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE path = ?", (path,)
        )
        row = cur.fetchone()
        return self._row_to_file(row) if row else None

    def all_message_ids(self) -> set[str]:
        """Get all message_ids in the index."""
        cur = self.conn.execute(
            "SELECT message_id FROM files WHERE message_id IS NOT NULL"
        )
        return {row["message_id"] for row in cur}

    def get_message_ids_for_folder(self, folder: str) -> dict[str, str]:
        """Get message_id -> path mapping for a folder."""
        cur = self.conn.execute(
            "SELECT message_id, path FROM files WHERE message_id IS NOT NULL AND path LIKE ?",
            (f"{folder}/%",)
        )
        return {row["message_id"]: row["path"] for row in cur}

    def all_content_hashes(self) -> set[str]:
        """Get all content hashes in the index."""
        cur = self.conn.execute("SELECT content_hash FROM files")
        return {row["content_hash"] for row in cur}

    def iter_files(
        self,
        folder: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> Iterator[IndexedFile]:
        """Iterate over indexed files with optional filters."""
        query = "SELECT * FROM files WHERE 1=1"
        params: list = []

        if folder:
            # Match files in folder (path starts with folder/)
            query += " AND path LIKE ?"
            params.append(f"{folder}/%")

        if start_date:
            query += " AND date >= ?"
            params.append(start_date.isoformat())

        if end_date:
            query += " AND date <= ?"
            params.append(end_date.isoformat())

        query += " ORDER BY date DESC"

        cur = self.conn.execute(query, params)
        for row in cur:
            yield self._row_to_file(row)

    def add_file(
        self,
        path: str,
        content_hash: str,
        message_id: str | None,
        date: datetime | None,
        from_addr: str,
        to_addr: str,
        cc_addr: str,
        subject: str,
        in_reply_to: str | None,
        references: str | None,
        thread_id: str | None,
        thread_slug: str | None,
        body_text: str | None,
        attachment_names: str | None,
        attachment_text: str | None,
        size: int,
        mtime: float,
    ) -> int:
        """Add or update a file in the index. Returns row id."""
        date_str = date.isoformat() if date else None
        cur = self.conn.execute(
            """INSERT INTO files (path, content_hash, message_id, date, from_addr, to_addr, cc_addr,
                                  subject, in_reply_to, references_, thread_id, thread_slug, body_text,
                                  attachment_names, attachment_text, size, mtime)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(path) DO UPDATE SET
                   content_hash = excluded.content_hash,
                   message_id = excluded.message_id,
                   date = excluded.date,
                   from_addr = excluded.from_addr,
                   to_addr = excluded.to_addr,
                   cc_addr = excluded.cc_addr,
                   subject = excluded.subject,
                   in_reply_to = excluded.in_reply_to,
                   references_ = excluded.references_,
                   thread_id = excluded.thread_id,
                   thread_slug = excluded.thread_slug,
                   body_text = excluded.body_text,
                   attachment_names = excluded.attachment_names,
                   attachment_text = excluded.attachment_text,
                   size = excluded.size,
                   mtime = excluded.mtime,
                   indexed_at = CURRENT_TIMESTAMP""",
            (path, content_hash, message_id, date_str, from_addr, to_addr, cc_addr,
             subject, in_reply_to, references, thread_id, thread_slug, body_text,
             attachment_names, attachment_text, size, mtime)
        )
        return cur.lastrowid or 0

    def remove_file(self, path: str) -> bool:
        """Remove a file from the index. Returns True if it existed."""
        cur = self.conn.execute("DELETE FROM files WHERE path = ?", (path,))
        return cur.rowcount > 0

    def clear(self) -> None:
        """Clear the entire index.

        Recreates the FTS table rather than letting triggers empty it row by row: those deletes fail ("database disk image
        is malformed") if it's out of step with `files`, which a rebuild should fix.
        """
        self._drop_fts()
        self.conn.execute("DELETE FROM files")
        self.conn.execute("DELETE FROM index_meta")
        self._create_fts()
        self.conn.commit()

    def rebuild(
        self,
        progress_callback=None,
        workers: int | None = None,
    ) -> tuple[int, int, int]:
        """Rebuild entire index from scratch.

        Args:
            progress_callback: Optional callback(current, total) for progress
            workers: Number of parallel workers (default: CPU count - 1, use 1 for serial)

        Returns:
            (indexed_count, skipped_count, error_count)
        """
        if workers is None:
            workers = DEFAULT_WORKERS

        # Clear existing
        self.clear()

        # Find all .eml files
        eml_files = list(iter_eml_files(self._root))

        total = len(eml_files)
        indexed = 0
        skipped = 0
        errors = 0

        if workers <= 1:
            # Serial mode
            for i, eml_path in enumerate(eml_files):
                if progress_callback:
                    progress_callback(i, total)
                try:
                    result = self._index_file(eml_path)
                    if result:
                        indexed += 1
                    else:
                        skipped += 1
                except Exception:
                    errors += 1
        else:
            # Parallel mode: parse files in parallel, insert serially
            args = [(p, self._root) for p in eml_files]
            completed = 0

            with ProcessPoolExecutor(max_workers=workers) as executor:
                futures = {executor.submit(_parse_eml_file, arg): arg for arg in args}

                for future in as_completed(futures):
                    completed += 1
                    if progress_callback:
                        progress_callback(completed, total)

                    try:
                        data = future.result()
                        if data is None:
                            skipped += 1
                        else:
                            self.add_file(**data)
                            indexed += 1
                    except Exception:
                        errors += 1

        self.conn.commit()

        # Save metadata
        git_sha = self.get_git_head()
        if git_sha:
            self.set_meta("git_sha", git_sha)
        self.set_meta("indexed_at", datetime.now().isoformat())
        self.set_meta("file_count", str(indexed))

        return indexed, skipped, errors

    def update(self, progress_callback=None) -> tuple[int, int, int]:
        """Incrementally update index based on git changes.

        Returns:
            (added, modified, deleted)
        """
        indexed_sha = self.get_indexed_sha()

        if not indexed_sha:
            # No previous index, do full rebuild
            indexed, _, _ = self.rebuild(progress_callback)
            return indexed, 0, 0

        # Get changed files since last index
        try:
            result = subprocess.run(
                ["git", "-C", str(self._root), "diff", "--name-status",
                 indexed_sha + "..HEAD", "--", "*.eml"],
                capture_output=True,
                text=True,
                check=True,
            )
        except subprocess.CalledProcessError:
            # Git error, fall back to full rebuild
            indexed, _, _ = self.rebuild(progress_callback)
            return indexed, 0, 0

        added = 0
        modified = 0
        deleted = 0

        for line in result.stdout.strip().split("\n"):
            if not line:
                continue

            parts = line.split("\t", 1)
            if len(parts) != 2:
                continue

            status, path = parts
            full_path = self._root / path

            if status == "D":
                # Deleted
                if self.remove_file(path):
                    deleted += 1
            elif status == "A":
                # Added
                if full_path.exists():
                    try:
                        if self._index_file(full_path):
                            added += 1
                    except Exception:
                        pass
            elif status in ("M", "R"):
                # Modified or renamed
                if full_path.exists():
                    try:
                        if self._index_file(full_path):
                            modified += 1
                    except Exception:
                        pass

        # Also check for untracked files
        try:
            result = subprocess.run(
                ["git", "-C", str(self._root), "ls-files", "--others",
                 "--exclude-standard", "*.eml"],
                capture_output=True,
                text=True,
                check=True,
            )
            for path in result.stdout.strip().split("\n"):
                if not path:
                    continue
                full_path = self._root / path
                if is_eml_path(path) and full_path.exists() and not self.get_by_path(path):
                    try:
                        if self._index_file(full_path):
                            added += 1
                    except Exception:
                        pass
        except subprocess.CalledProcessError:
            pass

        self.conn.commit()

        # Update metadata
        git_sha = self.get_git_head()
        if git_sha:
            self.set_meta("git_sha", git_sha)
        self.set_meta("indexed_at", datetime.now().isoformat())
        self.set_meta("file_count", str(self.file_count()))

        return added, modified, deleted

    def _decode_header(self, value: str | None) -> str:
        """Decode MIME-encoded header value (e.g., =?UTF-8?Q?...?=)."""
        if not value:
            return ""
        # Convert Header objects to string first
        if hasattr(value, '__class__') and value.__class__.__name__ == 'Header':
            value = str(value)
        try:
            decoded_parts = email.header.decode_header(value)
            result = ""
            for part, charset in decoded_parts:
                if isinstance(part, bytes):
                    result += part.decode(charset or 'utf-8', errors='replace')
                else:
                    result += part
            return result
        except Exception:
            return str(value)

    def _extract_attachments(self, msg) -> tuple[str | None, str | None]:
        """Extract attachment filenames and text content for FTS.

        Returns:
            (attachment_names, attachment_text) - comma-separated names and extracted text
        """
        names = []
        texts = []

        for part in msg.walk():
            content_disposition = part.get("Content-Disposition", "")
            if "attachment" not in content_disposition:
                # Also check for non-text parts with filenames (inline images, etc.)
                if part.get_content_maintype() in ("text", "multipart"):
                    continue
                if not part.get_filename():
                    continue

            filename = part.get_filename()
            if filename:
                # Decode MIME-encoded filename
                filename = self._decode_header(filename)
                names.append(filename)

            # Try to extract text from supported types
            payload = part.get_payload(decode=True)
            if not payload:
                continue

            content_type = part.get_content_type().lower()
            text = None

            # PDF text extraction
            if content_type == "application/pdf":
                text = self._extract_pdf_text(payload)
            # Office OOXML text extraction
            elif content_type in (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            ):
                text = self._extract_ooxml_text(payload, content_type)

            if text:
                texts.append(text)

        attachment_names = ", ".join(names) if names else None
        attachment_text = "\n\n".join(texts) if texts else None
        return attachment_names, attachment_text

    def _extract_pdf_text(self, data: bytes, max_pages: int = 10) -> str | None:
        """Extract text from PDF using PyMuPDF."""
        return pdf_text(data, max_pages)

    def _extract_ooxml_text(self, data: bytes, content_type: str) -> str | None:
        """Extract text from Office Open XML files (.docx, .xlsx, .pptx)."""
        try:
            zf = zipfile.ZipFile(io.BytesIO(data))

            if "wordprocessingml" in content_type:
                # DOCX: word/document.xml
                if "word/document.xml" in zf.namelist():
                    xml = zf.read("word/document.xml").decode("utf-8", errors="replace")
                    text = re.sub(r'<[^>]+>', ' ', xml)
                    text = re.sub(r'\s+', ' ', text).strip()
                    zf.close()
                    return text[:50000] if text else None

            elif "spreadsheetml" in content_type:
                # XLSX: xl/sharedStrings.xml contains text content
                if "xl/sharedStrings.xml" in zf.namelist():
                    xml = zf.read("xl/sharedStrings.xml").decode("utf-8", errors="replace")
                    text = re.sub(r'<[^>]+>', ' ', xml)
                    text = re.sub(r'\s+', ' ', text).strip()
                    zf.close()
                    return text[:50000] if text else None

            elif "presentationml" in content_type:
                # PPTX: ppt/slides/slide*.xml
                texts = []
                for name in sorted(zf.namelist()):
                    if name.startswith("ppt/slides/slide") and name.endswith(".xml"):
                        xml = zf.read(name).decode("utf-8", errors="replace")
                        text = re.sub(r'<[^>]+>', ' ', xml)
                        text = re.sub(r'\s+', ' ', text).strip()
                        texts.append(text)
                        if len(texts) >= 20:  # Limit slides
                            break
                zf.close()
                combined = "\n".join(texts)
                return combined[:50000] if combined else None

            zf.close()
            return None
        except Exception:
            return None

    def _index_file(self, path: Path) -> bool:
        """Index a single .eml file. Returns True if indexed."""
        try:
            stat = path.stat()
            raw = path.read_bytes()
            msg = email.message_from_bytes(raw)
        except Exception:
            return False

        rel_path = str(path.relative_to(self._root))
        sha = content_hash(raw)
        message_id = msg.get("Message-ID", "").strip() or None

        # Parse date
        date = None
        date_str = msg.get("Date", "")
        if date_str:
            try:
                date = email.utils.parsedate_to_datetime(date_str)
            except Exception:
                pass

        # Threading headers
        in_reply_to = msg.get("In-Reply-To", "").strip() or None
        references = msg.get("References", "").strip() or None

        # Decode MIME-encoded headers
        subject = self._decode_header(msg.get("Subject", ""))
        from_addr = self._decode_header(msg.get("From", ""))
        to_addr = self._decode_header(msg.get("To", ""))
        cc_addr = self._decode_header(msg.get("Cc", ""))

        # Compute thread_id from references chain or message_id
        thread_id = self._compute_thread_id(message_id, in_reply_to, references)
        thread_slug = self._compute_thread_slug(subject, thread_id)

        # Extract body text for FTS
        body_text = self._extract_body_text(msg)

        # Extract attachment info
        attachment_names, attachment_text = self._extract_attachments(msg)

        self.add_file(
            path=rel_path,
            content_hash=sha,
            message_id=message_id,
            date=date,
            from_addr=from_addr,
            to_addr=to_addr,
            cc_addr=cc_addr,
            subject=subject,
            in_reply_to=in_reply_to,
            references=references,
            thread_id=thread_id,
            thread_slug=thread_slug,
            body_text=body_text,
            attachment_names=attachment_names,
            attachment_text=attachment_text,
            size=stat.st_size,
            mtime=stat.st_mtime,
        )
        return True

    def _compute_thread_id(
        self,
        message_id: str | None,
        in_reply_to: str | None,
        references: str | None,
    ) -> str | None:
        """Compute thread_id from message threading headers.

        Thread ID is the root message-id of the thread (first in References,
        or In-Reply-To, or the message's own ID if it's a thread root).
        """
        if references:
            # First reference is the thread root
            refs = references.split()
            if refs:
                return refs[0].strip("<>")
        if in_reply_to:
            return in_reply_to.strip("<>")
        if message_id:
            return message_id.strip("<>")
        return None

    def _compute_thread_slug(self, subject: str, thread_id: str | None) -> str | None:
        """Compute URL-friendly thread slug from subject."""
        import re
        import hashlib

        if not subject:
            return None

        # Strip Re:/Fwd: prefixes
        clean = re.sub(r'^(Re|Fwd|Fw):\s*', '', subject, flags=re.IGNORECASE).strip()
        if not clean:
            clean = subject

        # Convert to slug
        slug = re.sub(r'[^a-zA-Z0-9]+', '-', clean.lower()).strip('-')[:50]

        # Add hash suffix for uniqueness
        if thread_id:
            hash_suffix = hashlib.sha256(thread_id.encode()).hexdigest()[:8]
            slug = f"{slug}-{hash_suffix}"

        return slug or None

    def _extract_body_text(self, msg) -> str | None:
        """Extract plain text body from email for FTS indexing."""
        body = ""

        if msg.is_multipart():
            for part in msg.walk():
                ct = part.get_content_type()
                if ct == "text/plain":
                    try:
                        # Use get_payload with decode=True for compatibility
                        payload = part.get_payload(decode=True)
                        if payload:
                            charset = part.get_content_charset() or 'utf-8'
                            try:
                                body += payload.decode(charset, errors='replace') + "\n"
                            except (LookupError, UnicodeDecodeError):
                                body += payload.decode('utf-8', errors='replace') + "\n"
                    except Exception:
                        pass
        else:
            if msg.get_content_type() == "text/plain":
                try:
                    payload = msg.get_payload(decode=True)
                    if payload:
                        charset = msg.get_content_charset() or 'utf-8'
                        try:
                            body = payload.decode(charset, errors='replace')
                        except (LookupError, UnicodeDecodeError):
                            body = payload.decode('utf-8', errors='replace')
                except Exception:
                    pass

        # Truncate to reasonable size for FTS
        return body[:50000] if body else None

    def _row_to_file(self, row: sqlite3.Row) -> IndexedFile:
        """Convert database row to IndexedFile."""
        date = None
        if row["date"]:
            try:
                date = datetime.fromisoformat(row["date"])
            except ValueError:
                pass

        indexed_at = datetime.now()
        if row["indexed_at"]:
            try:
                indexed_at = datetime.fromisoformat(row["indexed_at"])
            except ValueError:
                pass

        return IndexedFile(
            id=row["id"],
            path=row["path"],
            content_hash=row["content_hash"],
            message_id=row["message_id"],
            date=date,
            from_addr=row["from_addr"] or "",
            to_addr=row["to_addr"] or "",
            cc_addr=row["cc_addr"] or "",
            subject=row["subject"] or "",
            in_reply_to=row["in_reply_to"],
            references=row["references_"],
            thread_id=row["thread_id"],
            thread_slug=row["thread_slug"],
            body_text=row["body_text"],
            attachment_names=row["attachment_names"] if "attachment_names" in row.keys() else None,
            attachment_text=row["attachment_text"] if "attachment_text" in row.keys() else None,
            size=row["size"] or 0,
            mtime=row["mtime"] or 0.0,
            indexed_at=indexed_at,
        )

    def stats(self) -> dict:
        """Get index statistics."""
        cur = self.conn.execute("""
            SELECT
                COUNT(*) as total_files,
                COUNT(message_id) as with_message_id,
                COUNT(*) - COUNT(message_id) as without_message_id,
                SUM(size) as total_size,
                MIN(date) as oldest_date,
                MAX(date) as newest_date
            FROM files
        """)
        row = cur.fetchone()

        # Folder breakdown
        cur = self.conn.execute("""
            SELECT
                SUBSTR(path, 1, INSTR(path || '/', '/') - 1) as folder,
                COUNT(*) as count
            FROM files
            GROUP BY folder
            ORDER BY count DESC
            LIMIT 20
        """)
        folders = {r["folder"]: r["count"] for r in cur}

        return {
            "total_files": row["total_files"],
            "with_message_id": row["with_message_id"],
            "without_message_id": row["without_message_id"],
            "total_size": row["total_size"],
            "oldest_date": row["oldest_date"],
            "newest_date": row["newest_date"],
            "indexed_at": self.get_meta("indexed_at"),
            "git_sha": self.get_meta("git_sha"),
            "folders": folders,
        }

    # -------------------------------------------------------------------------
    # Search methods (for webapp)
    # -------------------------------------------------------------------------

    def search(
        self,
        query: str,
        limit: int = 50,
        offset: int = 0,
        folder: str | None = None,
    ) -> list[IndexedFile]:
        """Full-text search over indexed files."""
        sql = """
            SELECT f.* FROM files f
            JOIN files_fts fts ON f.id = fts.rowid
            WHERE files_fts MATCH ?
        """
        params: list = [query]

        if folder:
            sql += " AND f.path LIKE ?"
            params.append(f"{folder}/%")

        sql += " ORDER BY f.date DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        cur = self.conn.execute(sql, params)
        return [self._row_to_file(row) for row in cur]

    def search_count(self, query: str, folder: str | None = None) -> int:
        """Count search results."""
        sql = """
            SELECT COUNT(*) FROM files f
            JOIN files_fts fts ON f.id = fts.rowid
            WHERE files_fts MATCH ?
        """
        params: list = [query]

        if folder:
            sql += " AND f.path LIKE ?"
            params.append(f"{folder}/%")

        cur = self.conn.execute(sql, params)
        return cur.fetchone()[0]

    def get_thread(self, thread_id: str, limit: int = 100) -> list[IndexedFile]:
        """Get all messages in a thread by thread_id."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE thread_id = ? ORDER BY date ASC LIMIT ?",
            (thread_id, limit)
        )
        return [self._row_to_file(row) for row in cur]

    def get_thread_by_slug(self, slug: str, limit: int = 100) -> list[IndexedFile]:
        """Get all messages in a thread by thread_slug."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE thread_slug = ? ORDER BY date ASC LIMIT ?",
            (slug, limit)
        )
        return [self._row_to_file(row) for row in cur]

    def get_by_key_prefix(self, prefix: str) -> list[IndexedFile]:
        """Files whose content hash starts with `prefix` (hex), via the content-hash index."""
        if not re.fullmatch(r"[0-9a-f]+", prefix):
            return []
        cur = self.conn.execute(
            "SELECT * FROM files WHERE content_hash >= ? AND content_hash < ?",
            (prefix, prefix + "g"),
        )
        return [self._row_to_file(row) for row in cur]

    def thread_slugs(self, fts: str | None = None, limit: int = 50, offset: int = 0) -> list[str]:
        """Thread slugs, latest activity first (dates compared in UTC); with `fts`, threads with a matching message."""
        where = "thread_slug IS NOT NULL"
        params: list = []
        if fts:
            where += " AND id IN (SELECT rowid FROM files_fts WHERE files_fts MATCH ?)"
            params.append(fts)
        cur = self.conn.execute(
            f"SELECT thread_slug FROM files WHERE {where} GROUP BY thread_slug "
            "ORDER BY MAX(julianday(date)) DESC LIMIT ? OFFSET ?",
            (*params, limit, offset),
        )
        return [row[0] for row in cur]

    def get_threads_by_slugs(self, slugs: list[str]) -> dict[str, list[IndexedFile]]:
        """All messages of each thread, by slug; without `attachment_text` (extracted documents, often large)."""
        out: dict[str, list[IndexedFile]] = {slug: [] for slug in slugs}
        columns = ", ".join(
            "NULL AS attachment_text" if c == "attachment_text" else c
            for c in (r[1] for r in self.conn.execute("PRAGMA table_info(files)"))
        )
        for i in range(0, len(slugs), 500):
            chunk = slugs[i:i + 500]
            cur = self.conn.execute(
                f"SELECT {columns} FROM files WHERE thread_slug IN ({','.join('?' * len(chunk))})", chunk,
            )
            for row in cur:
                f = self._row_to_file(row)
                out[f.thread_slug].append(f)
        return out

    def get_replies(self, message_id: str, limit: int = 100) -> list[IndexedFile]:
        """Get direct replies to a message."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE in_reply_to LIKE ? ORDER BY date ASC LIMIT ?",
            (f"%{message_id}%", limit)
        )
        return [self._row_to_file(row) for row in cur]

    def get_recent(self, limit: int = 50, folder: str | None = None) -> list[IndexedFile]:
        """Get most recently indexed files."""
        if folder:
            cur = self.conn.execute(
                "SELECT * FROM files WHERE path LIKE ? ORDER BY date DESC LIMIT ?",
                (f"{folder}/%", limit)
            )
        else:
            cur = self.conn.execute(
                "SELECT * FROM files ORDER BY date DESC LIMIT ?",
                (limit,)
            )
        return [self._row_to_file(row) for row in cur]

    def get_folder_messages(
        self,
        folder: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[IndexedFile]:
        """Get messages in a folder with pagination."""
        cur = self.conn.execute(
            "SELECT * FROM files WHERE path LIKE ? ORDER BY date DESC LIMIT ? OFFSET ?",
            (f"{folder}/%", limit, offset)
        )
        return [self._row_to_file(row) for row in cur]

    def count_folder_messages(self, folder: str) -> int:
        """Count messages in a folder."""
        cur = self.conn.execute(
            "SELECT COUNT(*) FROM files WHERE path LIKE ?",
            (f"{folder}/%",)
        )
        return cur.fetchone()[0]

    def rebuild_fts(self) -> int:
        """Rebuild the FTS index from the files table; returns the number of files indexed.

        FTS5's `rebuild` command, not `DELETE FROM files_fts`: on an external-content table, a delete removes each row's
        terms as the files table spells them now, and corrupts an index that doesn't hold exactly those (e.g. an empty one).
        """
        self.conn.execute("INSERT INTO files_fts(files_fts) VALUES('rebuild')")
        self.conn.commit()
        return self.conn.execute("SELECT COUNT(*) FROM files").fetchone()[0]
