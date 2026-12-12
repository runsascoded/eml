"""`eml push` to an in-memory server."""
from eml.layouts.path_template import content_hash
from eml.syncs import SyncsDB

from fake_imap import FakeMessage
from project import Project, message, project  # noqa: F401


def test_messages_without_a_message_id_are_pushed_once(project: Project):
    anonymous = message(2, message_id=False)
    project.add("Inbox", message(1))
    project.add("Inbox", anonymous)
    project.index()
    codes = [project.push().exit_code, project.push().exit_code]
    assert [codes, sorted(project.server.contents()["INBOX"]), project.pushed()] == [
        [0, 0],
        sorted([(message(1), []), (anonymous, [])]),
        [("INBOX", "<1@x.invalid>"), ("INBOX", f"<{content_hash(anonymous)}@content-hash>")],
    ]


def test_read_starred_and_answered_state_carries_over(project: Project):
    project.add("Inbox", message(1), flags="")
    project.add("Inbox", message(2), flags="\\Seen \\Recent $Junk")
    project.add("Inbox", message(3), flags="\\Seen \\Flagged \\Answered")
    project.add("Inbox", message(4))  # state never recorded
    project.index()
    project.push()
    assert sorted(project.server.contents()["INBOX"]) == sorted([
        (message(1), []),
        (message(2), ["\\Seen"]),
        (message(3), ["\\Answered", "\\Flagged", "\\Seen"]),
        (message(4), []),
    ])


def test_undated_message_gets_the_source_servers_date(project: Project):
    project.add("Inbox", message(1), flags="", internal_date="05-Mar-2009 08:00:00 +0000")
    project.add("Inbox", message(2, date=False), flags="", internal_date="05-Mar-2009 08:00:00 +0000")
    project.index()
    project.push()
    dates = {m.raw: m.internal_date for m in project.server.folders["INBOX"].values()}
    from datetime import datetime, timezone
    from imaplib import Time2Internaldate
    assert dates == {
        message(1): Time2Internaldate(datetime(2026, 12, 1, 10, 1, tzinfo=timezone.utc).timestamp()),
        message(2, date=False): Time2Internaldate(datetime(2009, 3, 5, 8, tzinfo=timezone.utc).timestamp()),
    }


def test_folders_map_to_gmails_whatever_their_names(project: Project):
    """Folders named like a year, with `_`s, or with `/`s; ones that differ only where `_` is a SQL wildcard."""
    for n, folder in enumerate(["2007", "1_2015", "1x2015", "[Gmail]/All Mail", "Sent", "Archive"], 1):
        project.add(folder, message(n))
    project.index()
    project.push()
    assert project.pushed() == [
        ("1_2015", "<2@x.invalid>"),
        ("1x2015", "<3@x.invalid>"),
        ("2007", "<1@x.invalid>"),
        ("[Gmail]/All Mail", "<4@x.invalid>"),
        ("[Gmail]/All Mail", "<6@x.invalid>"),
        ("[Gmail]/Sent Mail", "<5@x.invalid>"),
    ]


def test_reconnects_after_a_dropped_connection(project: Project):
    for n in range(1, 4):
        project.add("Inbox", message(n))
    project.index()
    project.server.fail_next(1)
    result = project.push()
    assert [result.exit_code, sorted(raw for raw, _ in project.server.contents()["INBOX"]), project.server.logins] == [
        0, [message(1), message(2), message(3)], 2,
    ]


def test_stops_when_the_connection_stays_down(project: Project):
    for n in range(1, 10):
        project.add("Inbox", message(n))
    project.index()
    project.server.fail_next(100)
    result = project.push("-e", "2")
    with SyncsDB(project.root / ".eml") as db:
        runs = [(r.status, r.failed) for r in db.get_recent_sync_runs()]
    assert [result.exit_code, runs, project.pushed()] == [1, [("aborted", 2)], []]


def test_own_sent_mail_and_drafts_are_pushed_as_read(project: Project):
    for n, folder in enumerate(["Inbox", "Sent", "Draft"], 1):
        project.add(folder, message(n), flags="")
    project.index()
    project.push()
    assert {folder: msgs for folder, msgs in project.server.contents().items()} == {
        "INBOX": [(message(1), [])],
        "[Gmail]/Sent Mail": [(message(2), ["\\Seen"])],
        "[Gmail]/Drafts": [(message(3), ["\\Seen"])],
    }


def test_exclude_folders(project: Project):
    for n, folder in enumerate(["Inbox", "Bulk", "Notes"], 1):
        project.add(folder, message(n))
    project.index()
    codes = [project.push("-x", "Bulk", "-x", "Notes").exit_code, project.push("-x", "Bluk").exit_code]
    assert [codes, project.pushed()] == [[0, 1], [("INBOX", "<1@x.invalid>")]]


def test_skip_existing_skips_what_the_server_already_has(project: Project):
    """Message 1 reached the server another way (same Message-ID, other bytes); message 2 is in two local folders."""
    elsewhere = message(1).replace(b"Body 1", b"Body 1, delivered another way")
    project.server.folders["[Gmail]/All Mail"] = {1: FakeMessage(elsewhere)}
    project.add("Inbox", message(1))
    project.add("Inbox", message(2))
    project.add("Sent", message(2))
    project.add("Inbox", message(3))
    project.index()
    result = project.push("-s")
    contents = {folder: sorted(msgs) for folder, msgs in project.server.contents().items()}
    assert [result.exit_code, contents, project.pushed()] == [
        0,
        {"INBOX": [(message(2), []), (message(3), [])], "[Gmail]/All Mail": [(elsewhere, [])]},
        [("INBOX", "<2@x.invalid>"), ("INBOX", "<3@x.invalid>")],
    ]
