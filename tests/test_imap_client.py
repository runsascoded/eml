"""`IMAPClient` methods against canned server responses."""
from datetime import datetime, timezone

from pytest import raises

from eml.imap import IMAPClient, ServerMessage


class StubConn:
    """Answers each command with the next canned response, and records the commands."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.commands = []

    def __getattr__(self, name: str):
        def command(*args):
            self.commands.append((name, *args))
            return self.responses.pop(0)
        return command


def client(*responses) -> tuple[IMAPClient, StubConn]:
    c = IMAPClient("imap.invalid")
    c._conn = StubConn(*responses)
    return c, c._conn


def test_fetch_state_in_batches():
    c, conn = client(
        ("OK", [rb'1 (UID 3 FLAGS (\Seen $Junk) INTERNALDATE " 5-Mar-2009 08:00:00 +0000")', rb'2 (FLAGS (\Seen))']),
        ("OK", [rb'3 (INTERNALDATE "17-Jul-2026 02:44:25 -0700" FLAGS () UID 12)', None]),
    )
    assert [c.fetch_state([b"12", b"3", b"5"], batch_size=2), conn.commands] == [
        {3: ([r"\Seen", "$Junk"], "5-Mar-2009 08:00:00 +0000"), 12: ([], "17-Jul-2026 02:44:25 -0700")},
        [("uid", "FETCH", "3:5", "(FLAGS INTERNALDATE)"), ("uid", "FETCH", "12:12", "(FLAGS INTERNALDATE)")],
    ]


LIST = ("OK", [rb'(\HasNoChildren) "/" "INBOX"', rb'(\HasNoChildren) "/" "Annual Mtg 2011"'])


def test_create_folder_only_if_missing():
    c, conn = client(LIST, ("OK", [b"Success"]))
    c.create_folder("Annual Mtg 2011")
    c.create_folder("Design Materials")
    assert conn.commands == [("list",), ("create", '"Design Materials"')]


def test_create_folder_failure():
    c, _ = client(LIST, ("NO", [b"[CANNOT] Invalid folder name"]))
    with raises(RuntimeError, match=r"^Failed to create folder a//b: \[b'\[CANNOT\] Invalid folder name'\]$"):
        c.create_folder("a//b")


def test_fetch_overview():
    c, conn = client(("OK", [
        (rb"1 (UID 3 RFC822.SIZE 120 FLAGS (\Seen) BODY[HEADER.FIELDS (MESSAGE-ID DATE)] {70}", b"Message-ID:\r\n <a@x.invalid>\r\nDate: Tue, 1 Dec 2026 10:00:00 +0000\r\n\r\n"), b")",
        (rb"2 (UID 4 BODY[HEADER.FIELDS (MESSAGE-ID DATE)] {20}", b"Date: someday\r\n\r\n"), rb" FLAGS () RFC822.SIZE 99)",
    ]))
    assert c.fetch_overview([4, 3]) == [
        ServerMessage(3, [r"\Seen"], 120, "<a@x.invalid>", datetime(2026, 12, 1, 10, tzinfo=timezone.utc)),
        ServerMessage(4, [], 99, None, None),
    ]
