"""A project with mail pulled from one (pretend) server and a Gmail to push it to, for the push and flags tests."""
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

    def run(self, command: str, *args: str):
        return CliRunner().invoke(main, [command, "g", *args])

    def push(self, *args: str):
        return self.run("push", *args)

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
    for command in ("push", "flags"):
        monkeypatch.setattr(import_module(f"eml.cli.{command}"), "IMAPClient", server.client_class())
    return Project(tmp_path, server)
