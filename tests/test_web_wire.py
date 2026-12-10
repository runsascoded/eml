"""`eml web`'s wire-format routes (`/api/threads`, `/api/messages/…`) over a small indexed project."""
import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from eml.index import FileIndex
from eml.layouts.path_template import content_hash
from eml.web import app

SCHEMA = json.loads((Path(__file__).parent.parent / "schema" / "thread.schema.json").read_text())


def validator(name: str) -> Draft202012Validator:
    return Draft202012Validator(
        {"$ref": f"#/$defs/{name}", "$defs": SCHEMA["$defs"]},
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def errors(name: str, value: dict) -> list[str]:
    return [e.message for e in validator(name).iter_errors(value)]


# The reply's local time (19:39 -05:00) sorts before the original's (23:55 +00:00) as text, but is 44 minutes later.
ORIGINAL = b"""Message-ID: <orig@x.invalid>
Date: Tue, 1 Dec 2026 23:55:00 +0000
From: Sam Manager <sam@mgmt.invalid>
To: Pat Board <pat@example.invalid>
Subject: Leak into #608

A plumber can come Friday.
"""
REPLY = b"""Message-ID: <reply@x.invalid>
Date: Tue, 1 Dec 2026 19:39:00 -0500
From: Pat Board <pat@example.invalid>
To: Sam Manager <sam@mgmt.invalid>
Subject: Re: Leak into #608
In-Reply-To: <orig@x.invalid>
References: <orig@x.invalid>

Friday works.

On Tue, Dec 1, 2026, Sam Manager wrote:
> A plumber can come Friday.
"""
ARCHIVED_REPLY = b"Received: by archiver.invalid; Wed, 2 Dec 2026 01:00:00 +0000\n" + REPLY
INVOICE = (Path(__file__).parent.parent / "fixtures" / "eml" / "attachments-inline-cid.eml").read_bytes()
key = lambda raw: content_hash(raw)[:16]  # noqa: E731


@pytest.fixture
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    (tmp_path / ".eml").mkdir()
    for rel, raw in [
        ("INBOX/orig.eml", ORIGINAL),
        ("INBOX/reply.eml", REPLY),
        ("Sent/reply.eml", REPLY),  # the same message, filed twice
        ("Archive/reply.eml", ARCHIVED_REPLY),  # a copy with other bytes
        ("INBOX/invoice.eml", INVOICE),
    ]:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(raw)
    with FileIndex(tmp_path / ".eml") as db:
        db.rebuild(workers=1)
    monkeypatch.setenv("EML_ROOT", str(tmp_path))
    return TestClient(app)


def slugs(page: dict) -> list[str]:
    return [t["id"] for t in page["threads"]]


def test_thread_page_latest_first(client: TestClient):
    page = client.get("/api/threads").json()
    invoice, leak = slugs(page)
    assert [bool(re.fullmatch(r"[a-z0-9-]+", s)) for s in (leak, invoice)] == [True, True]
    assert errors("ThreadPage", page) == []
    assert page == {
        "threads": [
            {
                "id": invoice,
                "subject": "Invoice",
                "firstAt": "2026-12-03T08:00:00Z",
                "lastAt": "2026-12-03T08:00:00Z",
                "count": 1,
                "participants": [{"name": "Sam Manager", "addr": "sam@mgmt.invalid"}],
                "snippet": "Invoice attached.",
                "hasAttachments": True,
            },
            {
                "id": leak,
                "subject": "Leak into #608",
                "firstAt": "2026-12-01T23:55:00Z",
                "lastAt": "2026-12-02T00:39:00Z",
                "count": 2,
                "participants": [
                    {"name": "Sam Manager", "addr": "sam@mgmt.invalid"},
                    {"name": "Pat Board", "addr": "pat@example.invalid"},
                ],
                "snippet": "Friday works.",
                "hasAttachments": False,
            },
        ],
        "next": None,
    }


def test_thread_page_cursor_and_search(client: TestClient):
    first = client.get("/api/threads", params={"limit": 1}).json()
    second = client.get("/api/threads", params={"limit": 1, "cursor": first["next"]}).json()
    found = client.get("/api/threads", params={"q": "plumber friday"}).json()
    odd = client.get("/api/threads", params={"q": 'foo-bar "baz'}).json()
    assert [
        (len(first["threads"]), first["next"]),
        (len(second["threads"]), second["next"]),
        [t["subject"] for t in found["threads"]],
        odd,
    ] == [(1, "1"), (1, None), ["Leak into #608"], {"threads": [], "next": None}]


def test_thread_in_send_order_without_duplicates(client: TestClient):
    leak = slugs(client.get("/api/threads").json())[1]
    thread = client.get(f"/api/threads/{leak}").json()
    assert errors("Thread", thread) == []
    assert thread == {
        "id": leak,
        "subject": "Leak into #608",
        "firstAt": "2026-12-01T23:55:00Z",
        "lastAt": "2026-12-02T00:39:00Z",
        "messages": [
            {
                "id": key(ORIGINAL),
                "messageId": "<orig@x.invalid>",
                "sentAt": "2026-12-01T23:55:00Z",
                "from": {"name": "Sam Manager", "addr": "sam@mgmt.invalid"},
                "to": [{"name": "Pat Board", "addr": "pat@example.invalid"}],
                "cc": [],
                "subject": "Leak into #608",
                "snippet": "A plumber can come Friday.",
                "attachments": [],
            },
            {
                "id": min(key(REPLY), key(ARCHIVED_REPLY)),  # whatever order the copies were indexed in
                "messageId": "<reply@x.invalid>",
                "sentAt": "2026-12-02T00:39:00Z",
                "from": {"name": "Pat Board", "addr": "pat@example.invalid"},
                "to": [{"name": "Sam Manager", "addr": "sam@mgmt.invalid"}],
                "cc": [],
                "subject": "Re: Leak into #608",
                "snippet": "Friday works.",
                "attachments": [],
                "inReplyTo": "<orig@x.invalid>",
                "references": ["<orig@x.invalid>"],
            },
        ],
    }


def test_message_body_links_attachments(client: TestClient):
    body = client.get(f"/api/messages/{key(INVOICE)}").json()
    assert errors("Body", body) == []
    assert body == {
        "html": '<p>Invoice attached.</p><img src="cid:logo123" alt="Logo">',
        "text": "Invoice attached.",
        "attachments": [
            {
                "name": "logo.png", "size": 15, "contentType": "image/png", "contentId": "logo123", "inline": True,
                "url": "/api/attachment/INBOX/invoice.eml/logo.png",
                "thumbnailUrl": "/api/thumbnail/INBOX/invoice.eml/logo.png",
            },
            {
                "name": "Invoice 1.pdf", "size": 13, "contentType": "application/pdf",
                "url": "/api/attachment/INBOX/invoice.eml/Invoice%201.pdf",
            },
        ],
    }


def test_message_thread_and_missing(client: TestClient):
    leak = slugs(client.get("/api/threads").json())[1]
    assert [
        client.get(f"/api/messages/{key(REPLY)}/thread").json(),
        client.get("/api/messages/0123456789abcdef").status_code,
        client.get("/api/messages/not-hex/thread").status_code,
        client.get("/api/threads/no-such-thread").status_code,
    ] == [{"threadId": leak}, 404, 404, 404]
