"""`eml push` to an in-memory server."""
from importlib import import_module
from pathlib import Path

from click.testing import CliRunner
from pytest import fixture

from eml.cli import main
from eml.index import FileIndex
from eml.layouts import TreeLayout
from eml.layouts.path_template import content_hash
from eml.syncs import SyncsDB
from eml.uids import UidsDB

from fake_imap import FakeServer


def message(n: int, message_id: bool = True, date: bool = True) -> bytes:
    return "".join([
        f"Message-ID: <{n}@x.invalid>\n" if message_id else "",
        f"Date: Tue, 1 Dec 2026 10:0{n}:00 +0000\n" if date else "",
        f"From: pat@x.invalid\nSubject: Message {n}\n\nBody {n}\n",
    ]).encode()


class Project:
    """An indexed project whose `y` mail came from a server that had it at the given flags, and a Gmail to push to."""

    def __init__(self, root: Path, server: FakeServer):
        self.root, self.server, self.uid = root, server, 0

    def add(self, folder: str, raw: bytes, flags: str | None = None, internal_date: str | None = None) -> str:
        self.uid += 1
        with UidsDB(self.root / ".eml") as uids:
            path = TreeLayout(self.root).add_message("", raw, folder)
            uids.record_pull("y", folder, 1, self.uid, content_hash(raw), local_path=str(path.relative_to(self.root)))
            uids.record_server_uids("y", folder, 1, [(self.uid, None)])
            if flags is not None:
                uids.record_server_state("y", folder, 1, {self.uid: (flags.split(), internal_date)})
        return str(path.relative_to(self.root))

    def index(self):
        with FileIndex(self.root / ".eml") as db:
            db.rebuild(workers=1)

    def push(self, *args: str):
        return CliRunner().invoke(main, ["push", "g", *args])

    def pushed(self) -> list[tuple[str, str]]:
        with SyncsDB(self.root / ".eml") as db:
            return sorted((r["dest_folder"], r["message_id"]) for r in db.conn.execute("SELECT * FROM pushed_ids"))


@fixture
def project(tmp_path: Path, monkeypatch) -> Project:
    server = FakeServer({"INBOX": []})
    (tmp_path / ".eml").mkdir()
    (tmp_path / ".eml" / "config.yaml").write_text("accounts:\n  y: {type: imap, host: y.invalid, user: u, password: p, mode: pull}\n  g: {type: gmail, host: g.invalid, user: u, password: p, mode: push}\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("EML_ROOT", str(tmp_path))
    monkeypatch.setattr(import_module("eml.cli.push"), "IMAPClient", server.client_class())
    return Project(tmp_path, server)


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
