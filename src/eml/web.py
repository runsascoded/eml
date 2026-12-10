#!/usr/bin/env -S uv run
# /// script
# dependencies = ["fastapi", "uvicorn", "sse-starlette"]
# ///
"""Web UI for EML status monitoring.

Run with: eml web
Or directly: python -m eml.web
"""

import asyncio
import email
from email import policy
import json
import os
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
import uvicorn

from .config import get_eml_root, load_config
from .files import iter_eml_files
from .index import FileIndex, IndexedFile
from .syncs import get_syncs_db
from .thumbnails import get_or_create_thumbnail, is_supported_type
from .uids import get_uids_db
from .wire import Urls, fts_query, message_key, wire_body, wire_summary, wire_thread


app = FastAPI(title="EML Status")


@app.on_event("startup")
def cleanup_orphaned_syncs():
    """Clean up any orphaned running syncs on server startup."""
    try:
        root = get_eml_root()
        syncs_db_path = root / ".eml" / "syncs.db"
        if syncs_db_path.exists():
            with get_syncs_db(root) as db:
                # Clean up orphaned runs (running for >60 min with no live_progress)
                count = db.cleanup_stale_runs(max_age_minutes=60)
                if count > 0:
                    print(f"Cleaned up {count} orphaned sync run(s)")
                # Also clean any live_progress with no updates for >60s
                db.conn.execute("""
                    DELETE FROM live_progress
                    WHERE datetime(updated_at) < datetime('now', '-60 seconds')
                """)
                db.conn.commit()
    except Exception:
        pass  # Not in a project dir or no syncs.db


def get_index_db(root: Path) -> FileIndex:
    """Get FileIndex for the project."""
    return FileIndex(root / ".eml")


def extract_folder(path: str) -> str:
    """Extract folder name from path (e.g., 'Inbox/2023/...' -> 'Inbox')."""
    parts = path.split("/")
    return parts[0] if parts else ""


# Pattern to match "On <date> <name> wrote:" lines (various formats)
WROTE_PATTERN = re.compile(
    r'^On\s+.{10,80}\s+wrote:\s*$|'  # "On Mon, Jan 1, 2024 at 10:00 AM John wrote:"
    r'^-+\s*Original Message\s*-+|'  # "--- Original Message ---"
    r'^From:\s+.+$',  # "From: John Smith" in quoted headers
    re.MULTILINE | re.IGNORECASE
)


def extract_snippet(body_text: str | None, max_len: int = 150) -> str | None:
    """Extract a snippet from body text, excluding quoted content.

    Removes:
    - Lines starting with '>' (quoted text)
    - "On ... wrote:" attribution lines
    - Signature blocks (lines after "-- ")
    """
    if not body_text:
        return None

    lines = body_text.split('\n')
    clean_lines = []

    for line in lines:
        stripped = line.strip()
        # Skip empty lines at start
        if not clean_lines and not stripped:
            continue
        # Stop at signature delimiter
        if stripped == '--' or stripped == '-- ':
            break
        # Skip quoted lines
        if stripped.startswith('>'):
            continue
        # Skip "On ... wrote:" lines
        if WROTE_PATTERN.match(stripped):
            continue
        clean_lines.append(stripped)

    # Join and truncate
    text = ' '.join(clean_lines)
    # Collapse multiple spaces
    text = re.sub(r'\s+', ' ', text).strip()

    if len(text) > max_len:
        # Try to break at word boundary
        text = text[:max_len].rsplit(' ', 1)[0] + '…'

    return text if text else None


def get_root() -> Path:
    """Get project root, with fallback for when not in project dir."""
    try:
        return get_eml_root()
    except Exception:
        return Path.cwd()


@app.get("/api/health")
def api_health():
    """Check database health and provide rebuild suggestions."""
    root = get_root()
    eml_dir = root / ".eml"
    warnings = []

    # Check index.db
    index_db = eml_dir / "index.db"
    if not index_db.exists():
        warnings.append({
            "type": "missing_index",
            "message": "index.db not found",
            "fix": "Run: eml rebuild-index",
        })

    # Check uids.db
    uids_db = eml_dir / "uids.db"
    if not uids_db.exists():
        warnings.append({
            "type": "missing_uids_db",
            "message": "uids.db not found (needed for incremental pulls)",
            "fix": "Run: eml rebuild-uids",
        })

    return {
        "ok": len(warnings) == 0,
        "root": str(root),
        "warnings": warnings,
        "databases": {
            "index_db": {"exists": index_db.exists(), "size": index_db.stat().st_size if index_db.exists() else 0},
            "uids_db": {"exists": uids_db.exists(), "size": uids_db.stat().st_size if uids_db.exists() else 0},
        },
    }


@app.get("/api/accounts")
def api_accounts():
    """Get configured accounts with their modes."""
    root = get_root()
    config = load_config(root)
    accounts = []
    for name, acct in sorted(config.accounts.items()):
        accounts.append({
            "name": name,
            "type": acct.type,
            "user": acct.user,
            "host": acct.host,
            "mode": acct.mode,
        })
    return {"accounts": accounts}


@app.get("/api/folders")
def api_folders(account: str | None = None):
    """Get list of folders with activity."""
    root = get_root()
    with get_syncs_db(root) as db:
        folders = db.get_folders_with_activity(account=account)
        return {
            "folders": [
                {"account": acct, "folder": fld, "count": cnt}
                for acct, fld, cnt in folders
            ]
        }


@app.get("/api/status")
def api_status(account: str = "y", folder: str | None = None):
    """Get UID status summary. If folder is None, aggregate across all folders."""
    root = get_root()
    uids_db_path = root / ".eml" / "uids.db"
    if not uids_db_path.exists():
        return JSONResponse({"error": "No uids.db found"}, status_code=404)

    with get_uids_db(root) as db:
        if folder is None:
            # Aggregate across all folders for this account
            cur = db.conn.execute(
                "SELECT SUM(cnt) FROM (SELECT COUNT(*) as cnt FROM server_uids WHERE account = ? GROUP BY folder)",
                (account,)
            )
            server_count = cur.fetchone()[0] or 0

            cur = db.conn.execute(
                "SELECT SUM(cnt) FROM (SELECT COUNT(*) as cnt FROM pulled_uids WHERE account = ? GROUP BY folder)",
                (account,)
            )
            pulled_count = cur.fetchone()[0] or 0

            # For aggregated view, we can't easily compute unpulled without iterating folders
            # Just show the difference
            unpulled_count = max(0, server_count - pulled_count)

            return {
                "account": account,
                "folder": None,
                "uidvalidity": None,
                "server_uids": server_count,
                "pulled_uids": pulled_count,
                "unpulled_uids": unpulled_count,
                "no_message_id": 0,
                "timestamp": datetime.now().isoformat(),
            }

        # Single folder case
        uidvalidity = db.get_uidvalidity(account, folder)
        if not uidvalidity:
            # Try server_folders
            info = db.get_server_folder_info(account, folder)
            uidvalidity = info[0] if info else None

        if not uidvalidity:
            return JSONResponse({"error": f"No data for {account}/{folder}"}, status_code=404)

        server_count = db.get_server_uid_count(account, folder)
        pulled_count = db.get_pulled_count(account, folder, uidvalidity)
        unpulled_uids = db.get_unpulled_uids(account, folder, uidvalidity)
        no_mid_uids = db.get_uids_without_message_id(account, folder, uidvalidity)

        return {
            "account": account,
            "folder": folder,
            "uidvalidity": uidvalidity,
            "server_uids": server_count,
            "pulled_uids": pulled_count,
            "unpulled_uids": len(unpulled_uids),
            "no_message_id": len(no_mid_uids),
            "timestamp": datetime.now().isoformat(),
        }


# Gmail folder name mappings (from push.py)
FROM_GMAIL_FOLDER = {
    "[Gmail]/Sent Mail": "Sent",
    "[Gmail]/Drafts": "Draft",
    "[Gmail]/Trash": "Trash",
    "[Gmail]/Spam": "Bulk",
    "[Gmail]/All Mail": "Archive",
}


def normalize_gmail_folder(folder: str) -> str:
    """Convert Gmail folder names to local equivalents."""
    return FROM_GMAIL_FOLDER.get(folder, folder)


@app.get("/api/folder-stats")
def api_folder_stats():
    """Get per-folder stats: local .eml counts, plus counts per configured account."""
    root = get_root()
    config = load_config(root)

    # 1. Get local .eml counts from index.db
    local_by_folder: dict[str, int] = {}
    index_path = root / ".eml" / "index.db"
    if index_path.exists():
        try:
            conn = sqlite3.connect(index_path)
            conn.row_factory = sqlite3.Row
            cur = conn.execute("""
                SELECT
                    CASE
                        WHEN instr(path, '/') > 0
                        THEN substr(path, 1, instr(path, '/') - 1)
                        ELSE path
                    END as folder,
                    COUNT(*) as cnt
                FROM files
                GROUP BY folder
            """)
            for row in cur:
                local_by_folder[row["folder"]] = row["cnt"]
            conn.close()
        except Exception:
            pass

    # 2. Get per-account counts
    # For each configured account, get pulled (if pull/both) or pushed (if push/both) counts
    account_counts: dict[str, dict[str, int]] = {}  # account -> folder -> count

    for acct_name, acct in config.accounts.items():
        account_counts[acct_name] = {}
        mode = acct.mode

        # Pull accounts: get pulled counts from uids.db
        if mode in ('pull', 'both'):
            uids_db_path = root / ".eml" / "uids.db"
            if uids_db_path.exists():
                try:
                    with get_uids_db(root) as db:
                        cur = db.conn.execute(
                            "SELECT folder, COUNT(*) as cnt FROM pulled_uids WHERE account = ? GROUP BY folder",
                            (acct_name,)
                        )
                        for row in cur.fetchall():
                            account_counts[acct_name][row["folder"]] = row["cnt"]
                except Exception:
                    pass

        # Push accounts: get pushed counts from syncs.db
        if mode in ('push', 'both'):
            syncs_db_path = root / ".eml" / "syncs.db"
            if syncs_db_path.exists():
                try:
                    from .syncs import SyncsDB
                    syncs_db = SyncsDB(root / ".eml")
                    syncs_db.connect()
                    cur = syncs_db.conn.execute(
                        "SELECT dest_folder as folder, COUNT(*) as cnt FROM pushed_ids WHERE dest_account = ? GROUP BY dest_folder",
                        (acct_name,)
                    )
                    is_gmail = acct.type == "gmail"
                    for row in cur.fetchall():
                        # Normalize Gmail folder names to local equivalents
                        folder = normalize_gmail_folder(row["folder"]) if is_gmail else row["folder"]
                        # Add to existing count (for 'both' mode)
                        account_counts[acct_name][folder] = \
                            account_counts[acct_name].get(folder, 0) + row["cnt"]
                    syncs_db.disconnect()
                except Exception:
                    pass

    # Combine all folders
    all_folders = set(local_by_folder.keys())
    for counts in account_counts.values():
        all_folders |= set(counts.keys())

    # Build stats with per-account columns
    stats = []
    for folder in sorted(all_folders):
        row = {
            "folder": folder,
            "local": local_by_folder.get(folder, 0),
        }
        for acct_name in config.accounts:
            row[acct_name] = account_counts.get(acct_name, {}).get(folder, 0)
        stats.append(row)

    # Sort by local count descending
    stats.sort(key=lambda x: x["local"], reverse=True)

    return {
        "accounts": list(config.accounts.keys()),
        "folders": stats,
    }


@app.get("/api/histogram")
def api_histogram(account: str | None = None, folder: str | None = None, hours: int = 24):
    """Get hourly activity histogram with pull/push breakdown."""
    root = get_root()
    with get_syncs_db(root) as db:
        data = db.get_activity_by_hour(account=account, folder=folder, limit_hours=hours)
        return {
            "hours": hours,
            "data": data,  # Already in dict format from syncs.py
        }


@app.get("/api/recent")
def api_recent(limit: int = 20, account: str | None = None, folder: str | None = None, status: str | None = None):
    """Get recent activity (all pulls, including skipped/deduped and failures)."""
    root = get_root()

    # Get recent sync messages from syncs.db
    with get_syncs_db(root) as syncs_db:
        messages = syncs_db.get_recent_sync_messages(limit=limit, account=account, folder=folder, status=status)

    # Enrich with subject/date from index.db if available
    # Keyed by (path, message_id) - either can provide lookup
    msg_to_index: dict[tuple, IndexedFile] = {}
    with get_index_db(root) as index_db:
        for m in messages:
            info = None
            if m.path:
                info = index_db.get_by_path(m.path)
            elif m.message_id:
                info = index_db.get_by_message_id(m.message_id)
            if info:
                msg_to_index[(m.path, m.message_id)] = info

    # Map result to status for backwards compatibility
    result_to_status = {"fetched": "new", "pushed": "pushed", "skipped": "skipped", "failed": "failed"}

    def get_index_info(m):
        return msg_to_index.get((m.path, m.message_id))

    return {
        "pulls": [
            {
                "uid": m.uid,
                "folder": m.folder,
                "path": m.path,
                "pulled_at": m.synced_at.isoformat(),
                "status": result_to_status.get(m.result, m.result),
                "subject": get_index_info(m).subject if get_index_info(m) else None,
                "msg_date": get_index_info(m).date.isoformat() if get_index_info(m) and get_index_info(m).date else None,
            }
            for m in messages
        ]
    }


@app.get("/api/email/{path:path}")
def api_email(path: str):
    """Get email content as JSON."""
    from email import policy

    root = get_root()
    file_path = root / path

    # Security: ensure path is within root
    try:
        file_path = file_path.resolve()
        root_resolved = root.resolve()
        if not str(file_path).startswith(str(root_resolved)):
            return JSONResponse({"error": "Access denied"}, status_code=403)
    except Exception:
        return JSONResponse({"error": "Invalid path"}, status_code=400)

    if not file_path.exists() or not file_path.suffix == ".eml":
        return JSONResponse({"error": "Email not found"}, status_code=404)

    # Parse email
    with open(file_path, "rb") as f:
        msg = email.message_from_binary_file(f, policy=policy.default)

    # Extract headers
    headers = {
        "from": msg.get("From", ""),
        "to": msg.get("To", ""),
        "cc": msg.get("Cc", ""),
        "date": msg.get("Date", ""),
        "subject": msg.get("Subject", "(no subject)"),
        "message_id": msg.get("Message-ID", ""),
        "in_reply_to": msg.get("In-Reply-To", ""),
        "references": msg.get("References", ""),
    }

    # Get body (prefer HTML, fall back to plain)
    body_html = ""
    body_plain = ""
    if msg.is_multipart():
        for part in msg.walk():
            ct = part.get_content_type()
            if ct == "text/html" and not body_html:
                try:
                    body_html = part.get_content()
                except Exception:
                    pass
            elif ct == "text/plain" and not body_plain:
                try:
                    body_plain = part.get_content()
                except Exception:
                    pass
    else:
        ct = msg.get_content_type()
        try:
            content = msg.get_content()
            if ct == "text/html":
                body_html = content
            else:
                body_plain = content
        except Exception:
            body_plain = "(could not decode body)"

    # Get attachments and build cid map for inline images
    attachments = []
    cid_map: dict[str, str] = {}  # cid -> filename
    if msg.is_multipart():
        for part in msg.walk():
            filename = part.get_filename()
            if filename:
                payload = part.get_payload(decode=True)
                attachments.append({
                    "filename": filename,
                    "content_type": part.get_content_type(),
                    "size": len(payload) if payload else 0,
                })
                # Extract Content-ID for cid: URL mapping
                content_id = part.get("Content-ID", "")
                if content_id:
                    # Content-ID is usually <xxx>, strip angle brackets
                    cid = content_id.strip("<>")
                    cid_map[cid] = filename

    # Rewrite cid: URLs in HTML to use our attachment API
    if body_html and cid_map:
        def replace_cid(match: re.Match) -> str:
            cid = match.group(1)
            if cid in cid_map:
                filename = cid_map[cid]
                return f"/api/attachment/{path}/{quote(filename)}"
            return match.group(0)  # Return unchanged if not found

        body_html = re.sub(r'cid:([^"\'>\s]+)', replace_cid, body_html)

        # Wrap images with our attachment URLs in clickable links
        def wrap_img_in_link(match: re.Match) -> str:
            img_tag = match.group(0)
            src = match.group(1)
            # Only wrap images served from our attachment API
            if src.startswith('/api/attachment/'):
                return f'<a href="{src}" target="_blank" rel="noopener noreferrer">{img_tag}</a>'
            return img_tag

        body_html = re.sub(r'<img[^>]+src="(/api/attachment/[^"]+)"[^>]*>', wrap_img_in_link, body_html)

    return {
        "path": path,
        "size": file_path.stat().st_size,
        "headers": headers,
        "body_html": body_html,
        "body_plain": body_plain,
        "attachments": attachments,
    }


@app.get("/api/attachment/{path:path}/{filename}")
def api_attachment(path: str, filename: str):
    """Get an attachment from an email."""
    root = get_root()
    eml_path = root / path
    if not eml_path.exists():
        return JSONResponse({"error": f"Email not found: {path}"}, status_code=404)

    with open(eml_path, "rb") as f:
        msg = email.message_from_binary_file(f, policy=policy.default)

    # Find the attachment
    if msg.is_multipart():
        for part in msg.walk():
            part_filename = part.get_filename()
            if part_filename == filename:
                payload = part.get_payload(decode=True)
                content_type = part.get_content_type()
                if payload:
                    # Use RFC 5987 encoding for non-ASCII filenames
                    encoded_filename = quote(filename)
                    return Response(
                        content=payload,
                        media_type=content_type,
                        headers={
                            "Content-Disposition": f"inline; filename*=UTF-8''{encoded_filename}",
                        },
                    )

    return JSONResponse({"error": f"Attachment not found: {filename}"}, status_code=404)


@app.get("/api/thumbnail/{path:path}/{filename}")
def api_thumbnail(path: str, filename: str):
    """Get a thumbnail for an email attachment.

    Thumbnails are generated on-demand and cached by attachment content hash
    in .eml/thumbnails/. Identical attachments across emails share thumbnails.
    Returns WebP image for supported types, 404 for unsupported types.
    """
    root = get_root()
    eml_path = root / path
    if not eml_path.exists():
        return JSONResponse({"error": f"Email not found: {path}"}, status_code=404)

    with open(eml_path, "rb") as f:
        msg = email.message_from_binary_file(f, policy=policy.default)

    # Find the attachment
    if msg.is_multipart():
        for part in msg.walk():
            part_filename = part.get_filename()
            if part_filename == filename:
                content_type = part.get_content_type()

                # Check if we support this type
                if not is_supported_type(content_type):
                    return JSONResponse(
                        {"error": f"Unsupported type for thumbnails: {content_type}"},
                        status_code=404,
                    )

                payload = part.get_payload(decode=True)
                if not payload:
                    return JSONResponse({"error": "Empty attachment"}, status_code=404)

                # Get or generate thumbnail (cached by attachment content hash)
                eml_dir = root / ".eml"
                try:
                    thumb_data, was_cached = get_or_create_thumbnail(
                        eml_dir=eml_dir,
                        content_type=content_type,
                        attachment_data=payload,
                    )
                except ImportError as e:
                    return JSONResponse(
                        {"error": f"Thumbnails need the `attachments` extra (pip install 'eml-cli[attachments]'): {e}"},
                        status_code=501,
                    )

                if thumb_data is None:
                    return JSONResponse(
                        {"error": "Failed to generate thumbnail"},
                        status_code=500,
                    )

                return Response(
                    content=thumb_data,
                    media_type="image/webp",
                    headers={
                        "Cache-Control": "public, max-age=31536000, immutable",
                        "X-Thumbnail-Cached": "true" if was_cached else "false",
                    },
                )

    return JSONResponse({"error": f"Attachment not found: {filename}"}, status_code=404)


@app.get("/api/sync-runs")
def api_sync_runs(
    limit: int = 20,
    offset: int = 0,
    account: str | None = None,
    folder: str | None = None,
    operation: str | None = None,
):
    """Get recent sync runs (pull/push operations) with pagination."""
    root = get_root()
    with get_syncs_db(root) as db:
        runs = db.get_recent_sync_runs(
            limit=limit,
            offset=offset,
            account=account,
            folder=folder,
            operation=operation,
        )
        total = db.count_sync_runs(account=account, folder=folder, operation=operation)
        return {
            "runs": [
                {
                    "id": r.id,
                    "operation": r.operation,
                    "account": r.account,
                    "folder": r.folder,
                    "started_at": r.started_at.isoformat(),
                    "ended_at": r.ended_at.isoformat() if r.ended_at else None,
                    "status": r.status,
                    "total": r.total,
                    "fetched": r.fetched,
                    "skipped": r.skipped,
                    "failed": r.failed,
                    "error_message": r.error_message,
                }
                for r in runs
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
        }


@app.get("/api/sync-runs/{run_id}")
def api_sync_run_detail(run_id: int, message_status: str | None = None, limit: int = 100, offset: int = 0):
    """Get details of a specific sync run, including messages processed."""
    root = get_root()
    with get_syncs_db(root) as db:
        run = db.get_sync_run(run_id)
        if not run:
            return JSONResponse({"error": f"Sync run {run_id} not found"}, status_code=404)

        messages = db.get_run_messages(run_id, result=message_status, limit=limit, offset=offset)
        message_total = db.count_run_messages(run_id, result=message_status)

    # Enrich messages with subject/date/size from index.db
    # Look up by path first, then by message_id for failed/skipped without path
    msg_to_index: dict[tuple, IndexedFile] = {}
    with get_index_db(root) as index_db:
        for m in messages:
            info = None
            if m.path:
                info = index_db.get_by_path(m.path)
            if not info and m.message_id:
                info = index_db.get_by_message_id(m.message_id)
            if info:
                msg_to_index[(m.uid, m.message_id)] = info

    def enrich_message(m):
        info = msg_to_index.get((m.uid, m.message_id))
        # Use path from index.db if we found it by message_id but didn't have it in sync record
        path = m.path or (info.path if info else None)
        return {
            "uid": m.uid,
            "result": m.result,
            "message_id": m.message_id,
            "path": path,
            "content_hash": m.content_hash[:16] + "..." if m.content_hash else None,
            "error": m.error,
            "recorded_at": m.recorded_at.isoformat() if m.recorded_at else None,
            "subject": info.subject if info else None,
            "date": info.date.isoformat() if info and info.date else None,
            "size": info.size if info else None,
            "from_addr": info.from_addr if info else None,
        }

    return {
        "run": {
            "id": run.id,
            "operation": run.operation,
            "account": run.account,
            "folder": run.folder,
            "started_at": run.started_at.isoformat(),
            "ended_at": run.ended_at.isoformat() if run.ended_at else None,
            "status": run.status,
            "total": run.total,
            "fetched": run.fetched,
            "skipped": run.skipped,
            "failed": run.failed,
            "error_message": run.error_message,
        },
        "messages": [enrich_message(m) for m in messages],
        "message_total": message_total,
    }


@app.get("/api/folder/{account}/{folder}")
def api_folder_detail(account: str, folder: str, recent_limit: int = 50, runs_limit: int = 10):
    """Get folder detail: recent messages and sync runs for a specific folder."""
    root = get_root()

    # Get UID status from uids.db
    with get_uids_db(root) as uids_db:
        uidvalidity = uids_db.get_uidvalidity(account, folder)
        if not uidvalidity:
            info = uids_db.get_server_folder_info(account, folder)
            uidvalidity = info[0] if info else None

        server_count = uids_db.get_server_uid_count(account, folder) if uidvalidity else 0
        pulled_count = uids_db.get_pulled_count(account, folder, uidvalidity) if uidvalidity else 0

    # Get recent sync messages and runs from syncs.db
    with get_syncs_db(root) as syncs_db:
        messages = syncs_db.get_recent_sync_messages(
            limit=recent_limit, account=account, folder=folder
        )
        runs = syncs_db.get_recent_sync_runs(
            limit=runs_limit, account=account, folder=folder
        )

    # Enrich messages with subject/date from index.db
    path_to_index: dict[str, IndexedFile] = {}
    paths_to_lookup = [m.path for m in messages if m.path]
    if paths_to_lookup:
        with get_index_db(root) as index_db:
            for path in paths_to_lookup:
                info = index_db.get_by_path(path)
                if info:
                    path_to_index[path] = info

    # Map result to status for backwards compatibility
    result_to_is_new = {"fetched": True, "skipped": False, "failed": False}

    return {
            "account": account,
            "folder": folder,
            "uidvalidity": uidvalidity,
            "server_uids": server_count,
            "pulled_uids": pulled_count,
            "messages": [
                {
                    "uid": m.uid,
                    "folder": m.folder,
                    "path": m.path,
                    "pulled_at": m.synced_at.isoformat(),
                    "is_new": result_to_is_new.get(m.result, False),
                    "subject": path_to_index[m.path].subject if m.path and m.path in path_to_index else None,
                    "msg_date": path_to_index[m.path].date.isoformat() if m.path and m.path in path_to_index and path_to_index[m.path].date else None,
                }
                for m in messages
            ],
            "sync_runs": [
                {
                    "id": r.id,
                    "operation": r.operation,
                    "started_at": r.started_at.isoformat(),
                    "ended_at": r.ended_at.isoformat() if r.ended_at else None,
                    "status": r.status,
                    "total": r.total,
                    "fetched": r.fetched,
                    "skipped": r.skipped,
                    "failed": r.failed,
                }
                for r in runs
            ],
        }


@app.get("/api/folder-messages/{folder:path}")
def api_folder_messages(folder: str, limit: int = 50, offset: int = 0):
    """Get paginated list of messages in a folder from index.db.

    Unlike /api/folder/{account}/{folder} which shows recent sync activity,
    this endpoint returns all indexed messages in the folder.
    """
    root = get_root()
    with get_index_db(root) as db:
        total = db.count_folder_messages(folder)
        messages = db.get_folder_messages(folder, limit=limit, offset=offset)
        return {
            "folder": folder,
            "total": total,
            "limit": limit,
            "offset": offset,
            "messages": [
                {
                    "path": m.path,
                    "message_id": m.message_id,
                    "subject": m.subject,
                    "date": m.date.isoformat() if m.date else None,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                    "thread_slug": m.thread_slug,
                }
                for m in messages
            ],
        }


@app.get("/api/search")
def api_search(
    q: str,
    limit: int = 50,
    offset: int = 0,
    account: str | None = None,
    folder: str | None = None,
):
    """Full-text search over emails using index.db.

    The query supports FTS5 syntax:
    - Simple terms: `meeting report`
    - Phrases: `"board meeting"`
    - AND/OR: `budget OR finance`
    - NOT: `report NOT draft`
    - Column-specific: `from_addr:john subject:budget`

    Returns paginated results with total count for pagination UI.
    """
    root = get_root()
    with get_index_db(root) as db:
        try:
            total = db.search_count(query=q, folder=folder)
            results = db.search(query=q, limit=limit, offset=offset, folder=folder)
        except Exception as e:
            return JSONResponse({"error": f"Search error: {e}"}, status_code=400)

        return {
            "query": q,
            "total": total,
            "count": len(results),
            "offset": offset,
            "limit": limit,
            "results": [
                {
                    "folder": extract_folder(m.path),
                    "message_id": m.message_id,
                    "subject": m.subject,
                    "local_path": m.path,
                    "msg_date": m.date.isoformat() if m.date else None,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                    "thread_id": m.thread_id,
                    "thread_slug": m.thread_slug,
                }
                for m in results
            ],
        }


@app.get("/api/thread/{message_id:path}")
def api_thread(message_id: str, limit: int = 100):
    """Get all messages in a thread by Message-ID.

    First looks up the thread_id from message_id, then retrieves all messages
    in that thread using index.db.
    """
    root = get_root()
    with get_index_db(root) as db:
        # First, find the message by message_id to get its thread_id
        file = db.get_by_message_id(message_id)
        if not file:
            return JSONResponse({"error": f"Message not found: {message_id}"}, status_code=404)

        thread_id = file.thread_id
        if not thread_id:
            # No thread, return just this message
            messages = [file]
        else:
            messages = db.get_thread(thread_id=thread_id, limit=limit)

        thread_slug = messages[0].thread_slug if messages else None
        return {
            "message_id": message_id,
            "thread_id": thread_id,
            "thread_slug": thread_slug,
            "count": len(messages),
            "messages": [
                {
                    "id": message_key(m.content_hash),
                    "folder": extract_folder(m.path),
                    "subject": m.subject,
                    "message_id": m.message_id,
                    "thread_id": m.thread_id,
                    "thread_slug": m.thread_slug,
                    "local_path": m.path,
                    "msg_date": m.date.isoformat() if m.date else None,
                    "in_reply_to": m.in_reply_to,
                    "references": m.references,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                }
                for m in messages
            ],
        }


@app.get("/api/thread-by-id/{thread_id:path}")
def api_thread_by_id(thread_id: str, limit: int = 100):
    """Get all messages in a thread by thread_id directly using index.db.

    This is more efficient than /api/thread which looks up by message_id first.
    """
    root = get_root()
    with get_index_db(root) as db:
        messages = db.get_thread(thread_id=thread_id, limit=limit)
        thread_slug = messages[0].thread_slug if messages else None
        return {
            "thread_id": thread_id,
            "thread_slug": thread_slug,
            "count": len(messages),
            "messages": [
                {
                    "id": message_key(m.content_hash),
                    "folder": extract_folder(m.path),
                    "subject": m.subject,
                    "message_id": m.message_id,
                    "thread_id": m.thread_id,
                    "thread_slug": m.thread_slug,
                    "local_path": m.path,
                    "msg_date": m.date.isoformat() if m.date else None,
                    "in_reply_to": m.in_reply_to,
                    "references": m.references,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                }
                for m in messages
            ],
        }


def count_attachments(root: Path, local_path: str | None) -> int:
    """Count attachments in an .eml file."""
    if not local_path:
        return 0
    eml_path = root / local_path
    if not eml_path.exists():
        return 0
    try:
        with open(eml_path, "rb") as f:
            msg = email.message_from_binary_file(f, policy=policy.default)
        count = 0
        if msg.is_multipart():
            for part in msg.walk():
                if part.get_filename():
                    count += 1
        return count
    except Exception:
        return 0


@app.get("/api/thread-by-slug/{slug}")
def api_thread_by_slug(slug: str, limit: int = 100):
    """Get all messages in a thread by thread_slug using index.db.

    This is the preferred endpoint for thread URLs.
    """
    root = get_root()
    with get_index_db(root) as db:
        messages = db.get_thread_by_slug(slug=slug, limit=limit)
        if not messages:
            return JSONResponse({"error": "Thread not found"}, status_code=404)
        return {
            "thread_slug": slug,
            "thread_id": messages[0].thread_id,
            "count": len(messages),
            "messages": [
                {
                    "id": message_key(m.content_hash),
                    "folder": extract_folder(m.path),
                    "subject": m.subject,
                    "message_id": m.message_id,
                    "thread_id": m.thread_id,
                    "thread_slug": m.thread_slug,
                    "local_path": m.path,
                    "msg_date": m.date.isoformat() if m.date else None,
                    "in_reply_to": m.in_reply_to,
                    "references": m.references,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                    "attachment_count": count_attachments(root, m.path),
                    "snippet": extract_snippet(m.body_text),
                }
                for m in messages
            ],
        }


# Wire format (`schema/thread.schema.json`), for `eml.js`: threads by slug, messages by content-hash key.

THREAD_LIMIT = 1000


@app.get("/api/threads")
def api_threads(q: str | None = None, limit: int = 50, cursor: str | None = None):
    """A page of threads (`ThreadPage`), latest activity first; with `q`, threads with a message matching every word."""
    limit = max(1, min(limit, 200))
    offset = int(cursor) if cursor and cursor.isdigit() else 0
    with get_index_db(get_root()) as db:
        slugs = db.thread_slugs(fts_query(q) if q and q.strip() else None, limit + 1, offset)
        files = db.get_threads_by_slugs(slugs[:limit])
    return {
        "threads": [wire_summary(slug, files[slug]) for slug in slugs[:limit] if files[slug]],
        "next": str(offset + limit) if len(slugs) > limit else None,
    }


@app.get("/api/threads/{slug}")
def api_thread_wire(slug: str):
    """A thread (`Thread`), without bodies: fetch each with `/api/messages/{id}`."""
    with get_index_db(get_root()) as db:
        files = db.get_thread_by_slug(slug=slug, limit=THREAD_LIMIT)
    if not files:
        return JSONResponse({"error": "Thread not found"}, status_code=404)
    return wire_thread(slug, files)


def _message_file(db: FileIndex, key: str) -> IndexedFile | None:
    return next((f for f in db.get_by_key_prefix(key) if message_key(f.content_hash) == key), None)


def _url(route: str) -> Urls:
    return lambda path, name: f"/api/{route}/{quote(path)}/{quote(name, safe='')}"


@app.get("/api/messages/{key}")
def api_message_body(key: str):
    """A message's `Body`: its HTML and text as sent, and its attachments (linked)."""
    root = get_root()
    with get_index_db(root) as db:
        f = _message_file(db, key)
    if not f:
        return JSONResponse({"error": "Message not found"}, status_code=404)
    return wire_body(root, f, _url("attachment"), _url("thumbnail"))


@app.get("/api/messages/{key}/thread")
def api_message_thread(key: str):
    """The thread a message is in (for `/m/<id>` permalinks)."""
    with get_index_db(get_root()) as db:
        f = _message_file(db, key)
    if not f or not f.thread_slug:
        return JSONResponse({"error": "Message not found"}, status_code=404)
    return {"threadId": f.thread_slug}


@app.get("/api/replies/{message_id:path}")
def api_replies(message_id: str, limit: int = 100):
    """Get direct replies to a message using index.db."""
    root = get_root()
    with get_index_db(root) as db:
        messages = db.get_replies(message_id=message_id, limit=limit)
        return {
            "message_id": message_id,
            "count": len(messages),
            "replies": [
                {
                    "folder": extract_folder(m.path),
                    "message_id": m.message_id,
                    "local_path": m.path,
                    "msg_date": m.date.isoformat() if m.date else None,
                    "in_reply_to": m.in_reply_to,
                    "from_addr": m.from_addr,
                    "to_addr": m.to_addr,
                }
                for m in messages
            ],
        }


@app.post("/api/fts/rebuild")
def api_rebuild_fts():
    """Rebuild the full-text search index from index.db."""
    root = get_root()
    with get_index_db(root) as db:
        count = db.rebuild_fts()
        return {"status": "ok", "indexed": count}


@app.post("/api/sync-runs/cleanup-stale")
def api_cleanup_stale_runs(max_age_minutes: int = 60):
    """Mark stale running sync runs as aborted.

    Args:
        max_age_minutes: Consider runs stale if started more than this many minutes ago (default: 60)
    """
    root = get_root()
    with get_syncs_db(root) as db:
        count = db.cleanup_stale_runs(max_age_minutes)
        return {"status": "ok", "cleaned": count}


def _is_year_dir(name: str) -> bool:
    """Check if directory name looks like a year (YYYY)."""
    return len(name) == 4 and name.isdigit() and 1990 <= int(name) <= 2100


def _find_folder_roots(account_path: Path) -> list[Path]:
    """Find IMAP folder root directories within an account.

    A folder root is a directory that contains year (YYYY) subdirectories,
    indicating the start of our date-organized .eml tree.

    This handles nested IMAP folders like "Inbox/Subfolder" where the
    folder path is "Inbox/Subfolder" and it contains "2023/09/11/*.eml".
    """
    folder_roots = []

    def walk(path: Path, depth: int = 0):
        if depth > 10:  # Safety limit
            return

        if not path.is_dir():
            return

        # Check if this directory contains year subdirectories
        has_year_child = any(
            _is_year_dir(child.name) and child.is_dir()
            for child in path.iterdir()
            if not child.name.startswith(".")
        )

        if has_year_child:
            # This is a folder root
            folder_roots.append(path)
        else:
            # Keep looking in subdirectories
            for child in path.iterdir():
                if child.is_dir() and not child.name.startswith("."):
                    walk(child, depth + 1)

    walk(account_path)
    return folder_roots


@app.get("/api/fs-folders")
def api_fs_folders(account: str | None = None):
    """Get folders from filesystem layout.

    Lists folders by scanning for directories that contain YYYY
    subdirectories (date-organized .eml tree structure).

    Supports two layouts:
    1. Single-account: <root>/<folder>/YYYY/... (account defaults to "_")
    2. Multi-account: <root>/<account>/<folder>/YYYY/...
    """
    root = get_root()

    folders = []

    # First check if root itself contains folder roots (single-account layout)
    # by looking for directories with YYYY children directly under root
    root_folder_roots = _find_folder_roots(root)
    if root_folder_roots:
        # Single-account layout - folders are directly under root
        default_account = "_"
        if account and account != default_account:
            return {"folders": []}

        for folder_path in root_folder_roots:
            folder_name = str(folder_path.relative_to(root))
            eml_count = sum(1 for _ in iter_eml_files(folder_path))
            if eml_count > 0:
                folders.append({
                    "account": default_account,
                    "folder": folder_name,
                    "path": str(folder_path.relative_to(root)),
                    "eml_count": eml_count,
                })
    else:
        # Multi-account layout - look for account directories
        for path in root.iterdir():
            if not path.is_dir() or path.name.startswith("."):
                continue
            acct = path.name
            if account and acct != account:
                continue

            # Find folder roots (directories with YYYY children)
            for folder_path in _find_folder_roots(path):
                folder_name = str(folder_path.relative_to(path))
                eml_count = sum(1 for _ in iter_eml_files(folder_path))
                if eml_count > 0:
                    folders.append({
                        "account": acct,
                        "folder": folder_name,
                        "path": str(folder_path.relative_to(root)),
                        "eml_count": eml_count,
                    })

    # Sort by account, then folder name
    folders.sort(key=lambda x: (x["account"], x["folder"]))

    return {"folders": folders}


@app.get("/api/fs-emails/{account}/{folder:path}")
def api_fs_emails(
    account: str,
    folder: str,
    limit: int = 100,
    offset: int = 0,
    sort: str = "date_desc",
):
    """List emails in a folder from filesystem.

    Args:
        account: Account name (e.g., "y" or "_" for single-account repos)
        folder: Folder path, may contain slashes (e.g., "Inbox" or "Inbox/Subfolder")
        limit: Max emails to return
        offset: Offset for pagination
        sort: Sort order ("date_desc", "date_asc", "name")
    """
    from email import policy

    root = get_root()
    # For single-account repos, account="_" means folder is directly under root
    if account == "_":
        folder_path = root / folder
    else:
        folder_path = root / account / folder

    # Security check
    try:
        folder_path = folder_path.resolve()
        if not str(folder_path).startswith(str(root.resolve())):
            return JSONResponse({"error": "Access denied"}, status_code=403)
    except Exception:
        return JSONResponse({"error": "Invalid path"}, status_code=400)

    if not folder_path.exists() or not folder_path.is_dir():
        return JSONResponse({"error": "Folder not found"}, status_code=404)

    # Find all .eml files recursively
    eml_files = list(iter_eml_files(folder_path))

    # Sort files
    if sort == "date_desc":
        eml_files.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    elif sort == "date_asc":
        eml_files.sort(key=lambda p: p.stat().st_mtime)
    else:  # name
        eml_files.sort(key=lambda p: p.name)

    total = len(eml_files)
    eml_files = eml_files[offset : offset + limit]

    # Parse headers from each email
    emails = []
    for path in eml_files:
        rel_path = str(path.relative_to(root))
        try:
            with open(path, "rb") as f:
                # Only parse headers for speed
                msg = email.message_from_binary_file(f, policy=policy.default)

            emails.append({
                "path": rel_path,
                "subject": msg.get("Subject", "(no subject)"),
                "from": msg.get("From", ""),
                "to": msg.get("To", ""),
                "date": msg.get("Date", ""),
                "size": path.stat().st_size,
            })
        except Exception as e:
            emails.append({
                "path": rel_path,
                "subject": f"(error: {e})",
                "from": "",
                "to": "",
                "date": "",
                "size": path.stat().st_size,
            })

    return {
        "account": account,
        "folder": folder,
        "total": total,
        "offset": offset,
        "limit": limit,
        "emails": emails,
    }


@app.get("/api/fs-threads/{account}/{folder:path}")
def api_fs_threads(
    account: str,
    folder: str,
    limit: int = 50,
    offset: int = 0,
):
    """List threads (conversations) in a folder from index.db.

    Returns threads grouped by thread_id, showing only the latest message
    from each thread with a count of messages in that thread.

    Args:
        account: Account name (e.g., "y" or "_" for single-account repos)
        folder: Folder path (e.g., "Inbox")
        limit: Max threads to return
        offset: Offset for pagination
    """
    root = get_root()
    index_db = root / ".eml" / "index.db"

    if not index_db.exists():
        return JSONResponse(
            {"error": "index.db not found. Run 'eml rebuild-index' first."},
            status_code=404
        )

    # Build folder path pattern for SQL LIKE
    if account == "_":
        folder_pattern = f"{folder}/%"
    else:
        folder_pattern = f"{account}/{folder}/%"

    conn = sqlite3.connect(index_db)
    conn.row_factory = sqlite3.Row

    # Get total thread count
    count_sql = """
        SELECT COUNT(DISTINCT COALESCE(thread_id, path)) as cnt
        FROM files
        WHERE path LIKE ?
    """
    total = conn.execute(count_sql, (folder_pattern,)).fetchone()["cnt"]

    # Get threads: latest message per thread_id, ordered by max date
    # For messages without thread_id, treat each as its own thread
    threads_sql = """
        WITH thread_stats AS (
            SELECT
                COALESCE(thread_id, path) as tid,
                COUNT(*) as msg_count,
                MAX(date) as latest_date,
                GROUP_CONCAT(DISTINCT from_addr) as participants
            FROM files
            WHERE path LIKE ?
            GROUP BY COALESCE(thread_id, path)
        ),
        latest_messages AS (
            SELECT
                f.*,
                ts.msg_count,
                ts.participants,
                ROW_NUMBER() OVER (
                    PARTITION BY COALESCE(f.thread_id, f.path)
                    ORDER BY f.date DESC
                ) as rn
            FROM files f
            JOIN thread_stats ts ON COALESCE(f.thread_id, f.path) = ts.tid
            WHERE f.path LIKE ?
        )
        SELECT
            path, subject, from_addr, to_addr, date, size,
            thread_id, thread_slug, msg_count, participants
        FROM latest_messages
        WHERE rn = 1
        ORDER BY date DESC
        LIMIT ? OFFSET ?
    """

    rows = conn.execute(threads_sql, (folder_pattern, folder_pattern, limit, offset)).fetchall()
    conn.close()

    threads = []
    for row in rows:
        threads.append({
            "path": row["path"],
            "subject": row["subject"] or "(no subject)",
            "from": row["from_addr"] or "",
            "to": row["to_addr"] or "",
            "date": row["date"] or "",
            "size": row["size"] or 0,
            "thread_id": row["thread_id"],
            "thread_slug": row["thread_slug"],
            "msg_count": row["msg_count"],
            "participants": row["participants"] or "",
        })

    return {
        "account": account,
        "folder": folder,
        "total": total,
        "offset": offset,
        "limit": limit,
        "threads": threads,
    }


@app.get("/api/sync-status")
def api_sync_status():
    """Get current sync operation status from SQLite."""
    root = get_root()

    # Try new live_progress from syncs.db first
    syncs_db_path = root / ".eml" / "syncs.db"
    if syncs_db_path.exists():
        try:
            from .syncs import SyncsDB
            syncs_db = SyncsDB(root / ".eml")
            syncs_db.connect()
            live = syncs_db.get_live_progress()

            if live:
                # Check if progress is stale (no update in 60 seconds = likely crashed)
                updated_at = datetime.fromisoformat(live["updated_at"])
                stale_seconds = (datetime.now() - updated_at).total_seconds()

                if stale_seconds > 60:
                    # Auto-cleanup: preserve counts, mark run as aborted, clear live_progress
                    run_id = live["run_id"]
                    syncs_db.conn.execute("""
                        UPDATE sync_runs
                        SET status = 'aborted', ended_at = datetime('now'),
                            error_message = 'Sync process stopped unexpectedly',
                            fetched = ?, skipped = ?, failed = ?, total = ?
                        WHERE id = ? AND status = 'running'
                    """, (live["pushed"], live["skipped"], live["failed"],
                          live["total_msgs"], run_id))
                    syncs_db.conn.commit()
                    syncs_db.clear_live_progress(run_id)
                    syncs_db.disconnect()
                    return {"running": False}

                syncs_db.disconnect()
                return {
                    "running": True,
                    "run_id": live["run_id"],
                    "operation": live.get("operation", "push"),
                    "account": live.get("account"),
                    "folder": live.get("folder"),
                    "total": live["total_msgs"],
                    "completed": live["done_msgs"],
                    "pushed": live["pushed"],
                    "skipped": live["skipped"],
                    "failed": live["failed"],
                    "rate": live["rate"],
                    "eta_seconds": live["eta_seconds"],
                    "started": live["started_at"],
                    "updated": live["updated_at"],
                    "folders": live["folders"],
                    "workers": live["workers"],
                }
            syncs_db.disconnect()
        except Exception:
            pass  # Fall through to legacy sync-status.db

    # Legacy: sync-status.db
    db_path = root / ".eml" / "sync-status.db"
    if not db_path.exists():
        return {"running": False}

    try:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        cur = conn.execute("SELECT * FROM sync_status WHERE id = 1")
        row = cur.fetchone()
        conn.close()

        if not row:
            return {"running": False}

        status = dict(row)
        pid = status.get("pid")

        # Check if process is still running
        if pid:
            try:
                os.kill(pid, 0)  # Signal 0 just checks if process exists
            except OSError:
                # Process not running, stale status
                return {"running": False}

        return {
            "running": True,
            "operation": status.get("operation"),
            "account": status.get("account"),
            "folder": status.get("folder"),
            "total": status.get("total", 0),
            "completed": status.get("completed", 0),
            "skipped": status.get("skipped", 0),
            "failed": status.get("failed", 0),
            "current_subject": status.get("current_subject"),
            "started": status.get("started"),
            "pid": pid,
        }
    except Exception as e:
        return {"running": False, "error": str(e)}


@app.get("/api/stream")
async def api_stream(request: Request):
    """Server-Sent Events stream for real-time updates."""
    from sse_starlette.sse import EventSourceResponse

    async def event_generator():
        last_pulled_at = None
        last_sync_hash = None

        while True:
            # Check disconnection more aggressively
            try:
                if await request.is_disconnected():
                    return
            except Exception:
                return

            root = get_root()
            events = []

            # Check for new activity by comparing latest sync_run started_at and message count
            try:
                with get_syncs_db(root) as db:
                    # Use sync_runs.started_at + message count as change detection
                    cur = db.conn.execute("""
                        SELECT MAX(started_at) as max_at, COUNT(*) as msg_cnt
                        FROM sync_runs r
                        LEFT JOIN sync_run_messages m ON r.id = m.run_id
                    """)
                    row = cur.fetchone()
                    current_max = f"{row['max_at']}:{row['msg_cnt']}" if row else None

                    if current_max and current_max != last_pulled_at:
                        last_pulled_at = current_max
                        # Get latest stats
                        events.append({
                            "event": "status",
                            "data": json.dumps(api_status())
                        })
                        events.append({
                            "event": "recent",
                            "data": json.dumps(api_recent())
                        })
            except Exception:
                pass

            # Check for sync status changes (use updated_at for live progress detection)
            try:
                sync = api_sync_status()
                # Include updated_at to detect live progress changes
                sync_hash = f"{sync.get('completed', 0)}:{sync.get('skipped', 0)}:{sync.get('running', False)}:{sync.get('updated', '')}"
                if sync_hash != last_sync_hash:
                    last_sync_hash = sync_hash
                    events.append({
                        "event": "sync",
                        "data": json.dumps(sync)
                    })
            except Exception:
                pass

            for event in events:
                yield event

            await asyncio.sleep(1)  # Poll every second

    return EventSourceResponse(event_generator(), ping=15)  # Ping every 15s to detect dead connections


@app.get("/", response_class=HTMLResponse)
def dashboard():
    """Serve the React build."""
    ui_dist = Path(__file__).parent.parent.parent / "ui" / "dist" / "index.html"
    if not ui_dist.exists():
        return HTMLResponse(
            "<h1>UI not built</h1><p>Run <code>cd ui && pnpm build</code> to build the React frontend.</p>",
            status_code=503,
        )
    return HTMLResponse(ui_dist.read_text())


# Serve static assets from ui/dist if available
_ui_dist_dir = Path(__file__).parent.parent.parent / "ui" / "dist"
if _ui_dist_dir.exists():
    from fastapi.staticfiles import StaticFiles
    app.mount("/assets", StaticFiles(directory=_ui_dist_dir / "assets"), name="assets")


@app.get("/{path:path}", response_class=HTMLResponse)
def spa_catchall(path: str):
    """Catch-all: serve static files from ui/dist, or index.html for SPA routing."""
    # Check if it's a static file in ui/dist
    static_path = _ui_dist_dir / path
    if static_path.is_file() and _ui_dist_dir.exists():
        content = static_path.read_bytes()
        # Guess content type
        suffix = static_path.suffix.lower()
        media_types = {
            ".svg": "image/svg+xml",
            ".png": "image/png",
            ".ico": "image/x-icon",
            ".js": "application/javascript",
            ".css": "text/css",
            ".json": "application/json",
        }
        media_type = media_types.get(suffix, "application/octet-stream")
        return Response(content=content, media_type=media_type)

    # Otherwise serve index.html for SPA routing
    index_path = _ui_dist_dir / "index.html"
    if not index_path.exists():
        return HTMLResponse(
            "<h1>UI not built</h1><p>Run <code>cd ui && pnpm build</code> to build the React frontend.</p>",
            status_code=503,
        )
    return HTMLResponse(index_path.read_text())


def main(host: str = "127.0.0.1", port: int = 8765, reload: bool = False, reload_delay: float = 0.5):
    """Run the web server."""
    ui_dist = Path(__file__).parent.parent.parent / "ui" / "dist"
    if not ui_dist.exists():
        print(f"Warning: UI not built. Run 'cd ui && pnpm build' first.")
    print(f"Starting EML web UI at http://{host}:{port}")

    # Common options to prevent shutdown hangs
    common_opts = {
        "host": host,
        "port": port,
        "log_level": "warning",
        "timeout_graceful_shutdown": 2,  # Force shutdown after 2s (prevents hang on Ctrl+C)
    }

    if reload:
        # Use string import for reload to work properly
        # Note: reload mode can hang on Ctrl+C due to SSE connections.
        # If this happens, use `kill -9` or try: uv add watchfiles
        uvicorn.run(
            "eml.web:app",
            **common_opts,
            reload=True,
            reload_delay=reload_delay,
            reload_dirs=[str(Path(__file__).parent)],
            reload_includes=["*.py"],  # Only watch Python files
        )
    else:
        uvicorn.run(app, **common_opts)


if __name__ == "__main__":
    main()
