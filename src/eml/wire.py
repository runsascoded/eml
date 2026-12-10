"""eml's index and `.eml` files → the wire format (`schema/thread.schema.json`) that `eml web` serves to `eml.js`.

A message's id is the first 16 hex digits of its content hash: stable across reindexing, and the same for copies of one
message in several folders, which a thread shows once.
"""
import re
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from .index import IndexedFile
from .message import EPOCH, MSG_ID_RE, addresses, parse_message
from .preview import preview_text

KEY_LEN = 16


def message_key(content_hash: str) -> str:
    return content_hash[:KEY_LEN]


def iso(date: datetime | None, mtime: float | None = None) -> str:
    """A message's date as `YYYY-MM-DDTHH:MM:SSZ`; the file's mtime when it has none."""
    if date is None:
        if mtime is None:
            return EPOCH
        date = datetime.fromtimestamp(mtime, timezone.utc)
    if date.tzinfo is None:
        date = date.replace(tzinfo=timezone.utc)
    return date.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def unfold(value: str | None) -> str | None:
    return re.sub(r"\s*\r?\n\s*", " ", value).strip() if value else value


def header_addresses(value: str | None) -> list[dict]:
    return addresses(unfold(value)) if value else []


def unique(files: list[IndexedFile]) -> list[IndexedFile]:
    """In send order, one per message: copies filed in several folders share a Message-ID (their bytes, and so content
    hashes, can differ by a header or two) or, lacking one, a content hash. The copy with the lowest hash stands for
    them all, so a message's id doesn't depend on the order its copies were indexed in."""
    seen: set[str] = set()
    out = []
    for f in sorted(files, key=lambda f: (iso(f.date, f.mtime), f.content_hash)):
        keys = {message_key(f.content_hash)} | ({f.message_id.strip()} if f.message_id else set())
        if not keys & seen:
            out.append(f)
        seen |= keys
    return out


def wire_message(f: IndexedFile) -> dict:
    """A message as the index knows it: headers, a server-computed snippet, attachment names; no body."""
    m: dict = {"id": message_key(f.content_hash)}
    if f.message_id:
        m["messageId"] = f.message_id
    m |= {
        "sentAt": iso(f.date, f.mtime),
        "from": (header_addresses(f.from_addr) or [{"name": None, "addr": None}])[0],
        "to": header_addresses(f.to_addr),
        "cc": header_addresses(f.cc_addr),
        "subject": unfold(f.subject) or None,
    }
    if f.body_text and (snippet := preview_text(f.body_text)):
        m["snippet"] = snippet
    m["attachments"] = [{"name": n.strip()} for n in (f.attachment_names or "").split(",") if n.strip()]
    if f.in_reply_to:
        ids = MSG_ID_RE.findall(f.in_reply_to)
        m["inReplyTo"] = ids[0] if ids else f.in_reply_to.strip()
    if (references := MSG_ID_RE.findall(f.references or "")):
        m["references"] = references
    return m


def wire_thread(slug: str, files: list[IndexedFile]) -> dict:
    messages = [wire_message(f) for f in unique(files)]
    return {
        "id": slug,
        "subject": messages[0]["subject"],
        "firstAt": messages[0]["sentAt"],
        "lastAt": messages[-1]["sentAt"],
        "messages": messages,
    }


def wire_summary(slug: str, files: list[IndexedFile]) -> dict:
    """A thread-list row: senders in the order they first wrote, the latest message's preview."""
    msgs = unique(files)
    participants: list[dict] = []
    seen: set[str] = set()
    for f in msgs:
        for a in header_addresses(f.from_addr)[:1]:
            key = (a["addr"] or a["name"] or "").lower()
            if key not in seen:
                seen.add(key)
                participants.append(a)
    summary = {
        "id": slug,
        "subject": unfold(msgs[0].subject) or None,
        "firstAt": iso(msgs[0].date, msgs[0].mtime),
        "lastAt": iso(msgs[-1].date, msgs[-1].mtime),
        "count": len(msgs),
        "participants": participants,
    }
    latest = next((f for f in reversed(msgs) if f.body_text), None)
    if latest and (snippet := preview_text(latest.body_text)):
        summary["snippet"] = snippet
    summary["hasAttachments"] = any(f.attachment_names for f in msgs)
    return summary


Urls = Callable[[str, str], str]


def wire_body(root: Path, f: IndexedFile, attachment_url: Urls, thumbnail_url: Urls) -> dict:
    """A message's `Body`: parsed from its `.eml`, attachments linked to `eml web`'s attachment and thumbnail routes."""
    msg = parse_message((root / f.path).read_bytes(), id=message_key(f.content_hash), fallback_date=iso(f.date, f.mtime))
    attachments = []
    for att in msg["attachments"]:
        att = att | {"url": attachment_url(f.path, att["name"])}
        if att.get("contentType", "").startswith("image/"):
            att["thumbnailUrl"] = thumbnail_url(f.path, att["name"])
        attachments.append(att)
    return {"html": msg["html"], "text": msg["text"], "attachments": attachments}


def fts_query(q: str) -> str:
    """A reader's search words → an FTS5 query matching all of them (each quoted, so punctuation can't break the syntax)."""
    return " ".join('"' + word.replace('"', '""') + '"' for word in q.split())
