"""MIME → eml's wire-format `Message` (`schema/thread.schema.json`).

`eml.js/parse` (TS, postal-mime) is the twin for Workers and browsers; `fixtures/eml/` holds the two equal. Content is as
sent: nothing is redacted or rewritten. Two interpretations, both as mail clients make them: a Google Groups "'X' via
Group" sender is replaced by the original sender (`X-Original-From`, else `X-Original-Sender`), and a missing `Date`
falls back to the first `Received` header's timestamp.
"""
import re
from datetime import datetime, timezone
from email import message_from_bytes, policy
from email.message import EmailMessage, Message
from email.utils import getaddresses, parsedate_to_datetime
from typing import Iterator

MSG_ID_RE = re.compile(r"<[^<>\s]+>")
VIA_RE = re.compile(r"^'?(.*?)'? via .+$")
CID_RE = re.compile(r"""cid:([^"'\s>)]+)""", re.I)
EPOCH = "1970-01-01T00:00:00Z"


def is_group(addr: str | None) -> bool:
    return bool(addr) and addr.lower().endswith("@googlegroups.com")


def addresses(value) -> list[dict]:
    """A parsed address header (or any address-list string) → wire `Address`es; groups are flattened."""
    if value is None:
        return []
    pairs = (
        [(a.display_name, a.addr_spec) for a in value.addresses]
        if hasattr(value, "addresses")
        else getaddresses([str(value)])
    )
    return [{"name": name or None, "addr": addr or None} for name, addr in pairs if name or addr]


def sender(msg: Message) -> dict:
    """The From address, with a Google Groups wrapper ("'Pat' via Board <board@…>") replaced by the original sender."""
    froms = addresses(msg.get("From"))
    first = froms[0] if froms else {"name": None, "addr": None}
    via = VIA_RE.match(first["name"] or "")
    if not (via or is_group(first["addr"])):
        return first
    original = addresses(msg.get("X-Original-From"))
    if original and original[0]["addr"] and not is_group(original[0]["addr"]):
        return original[0]
    alt = str(msg.get("X-Original-Sender") or "").strip()
    if is_group(first["addr"]) and alt and not is_group(alt):
        return {"name": via.group(1) if via else first["name"], "addr": alt}
    return first


def iso_utc(value: str) -> str | None:
    """An RFC 5322 date → `YYYY-MM-DDTHH:MM:SSZ` (zone-less dates read as UTC); None if unparseable."""
    try:
        d = parsedate_to_datetime(value.strip())
    except (TypeError, ValueError, IndexError):
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sent_at(msg: Message, fallback: str | None = None) -> str:
    """`Date`, else the first `Received` header's timestamp, else `fallback`, else the epoch."""
    candidates = [msg.get("Date")]
    if (received := msg.get_all("Received")):
        candidates.append(str(received[0]).rsplit(";", 1)[-1])
    for value in candidates:
        if value and (iso := iso_utc(str(value))):
            return iso
    return fallback or EPOCH


def content(part: Message | None) -> str | None:
    """A text part's decoded content, with CRLFs as LFs and trailing whitespace trimmed."""
    if part is None:
        return None
    try:
        text = part.get_content()
    except (LookupError, ValueError):
        text = (part.get_payload(decode=True) or b"").decode("utf-8", errors="replace")
    return text.replace("\r\n", "\n").rstrip()


def leaves(part: Message) -> Iterator[Message]:
    """Non-multipart parts in order; an attached message (`message/rfc822`) is a leaf, not descended into."""
    if part.is_multipart() and part.get_content_type() != "message/rfc822":
        for sub in part.iter_parts() if isinstance(part, EmailMessage) else part.get_payload():
            yield from leaves(sub)
    else:
        yield part


def attachments(msg: Message, body_parts: list[Message], html: str | None) -> list[dict]:
    """Named parts other than the bodies; those whose `Content-ID` the HTML references are marked `inline`."""
    referenced = set(CID_RE.findall(html or ""))
    out = []
    for part in leaves(msg):
        if any(part is b for b in body_parts):
            continue
        name = part.get_filename()
        if not name:
            continue
        payload = part.get_payload(decode=True) or b""
        att = {"name": name, "size": len(payload), "contentType": part.get_content_type()}
        cid = str(part.get("Content-ID") or "").strip().strip("<>")
        if cid:
            att["contentId"] = cid
            if cid in referenced:
                att["inline"] = True
        out.append(att)
    return out


def parse_message(raw: bytes, id: str, fallback_date: str | None = None) -> dict:
    """Raw `.eml` bytes → a wire-format `Message`, bodies and attachment list included."""
    msg = message_from_bytes(raw, policy=policy.default)
    html_part = msg.get_body(preferencelist=("html",))
    text_part = msg.get_body(preferencelist=("plain",))
    if html_part is not None and html_part.get_content_type() != "text/html":
        html_part = None
    if text_part is not None and text_part.get_content_type() != "text/plain":
        text_part = None
    html = content(html_part)
    subject = msg.get("Subject")
    out: dict = {"id": id}
    if (message_id := str(msg.get("Message-ID") or "").strip()):
        out["messageId"] = message_id
    out |= {
        "sentAt": sent_at(msg, fallback_date),
        "from": sender(msg),
        "to": addresses(msg.get("To")),
        "cc": addresses(msg.get("Cc")),
    }
    if (bcc := addresses(msg.get("Bcc"))):
        out["bcc"] = bcc
    out |= {
        "subject": None if subject is None else re.sub(r"\s*\r?\n\s+", " ", str(subject)).strip(),
        "html": html,
        "text": content(text_part),
        "attachments": attachments(msg, [p for p in (html_part, text_part) if p is not None], html),
    }
    in_reply_to = str(msg.get("In-Reply-To") or "").strip()
    if in_reply_to:
        ids = MSG_ID_RE.findall(in_reply_to)
        out["inReplyTo"] = ids[0] if ids else in_reply_to
    if (references := MSG_ID_RE.findall(str(msg.get("References") or ""))):
        out["references"] = references
    return out
