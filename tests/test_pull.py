"""`eml pull` against an in-memory server."""
import re
from importlib import import_module
from pathlib import Path

from click.testing import CliRunner
from pytest import fixture, mark

from eml.cli import main
from eml.files import iter_eml_files
from eml.syncs import SyncsDB

from fake_imap import FakeMessage, FakeServer


def message(n: int) -> FakeMessage:
    return FakeMessage(f"Message-ID: <{n}@x.invalid>\nDate: Tue, 1 Dec 2026 10:0{n}:00 +0000\nFrom: pat@x.invalid\nSubject: Message {n}\n\nBody {n}\n".encode())


@fixture
def server(tmp_path: Path, monkeypatch) -> FakeServer:
    server = FakeServer({"Inbox": [message(n) for n in range(1, 4)], "Sent": [message(4)]})
    (tmp_path / ".eml").mkdir()
    (tmp_path / ".eml" / "config.yaml").write_text("layout: flat\naccounts:\n  y: {type: imap, host: imap.invalid, user: u, password: p, mode: pull}\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("EML_ROOT", str(tmp_path))
    monkeypatch.setattr(import_module("eml.cli.pull"), "IMAPClient", server.client_class())
    return server


def pull(*args: str):
    return CliRunner().invoke(main, ["pull", "y", *args])


def local() -> list[str]:
    root = Path.cwd()
    return [re.sub(r"[0-9a-f]{8}_", "", str(p.relative_to(root))) for p in sorted(iter_eml_files(root), key=lambda p: (p.parent, p.name.split("_", 1)[1]))]


ALL = ["Inbox/message_1.eml", "Inbox/message_2.eml", "Inbox/message_3.eml", "Sent/message_4.eml"]


@mark.parametrize("jobs", ["1", "2"])
def test_pull_all_folders_then_only_whats_new(server: FakeServer, jobs: str):
    first = pull("-j", jobs)
    server.folders["Sent"][2] = message(5)
    second = pull("-j", jobs, "-T", "0")
    assert [first.exit_code, second.exit_code, re.findall(r"Total fetched: (\d+)", first.output + second.output), local()] == [
        0, 0, ["4", "1"], [*ALL, "Sent/message_5.eml"],
    ]


@mark.parametrize("jobs", ["1", "2"])
def test_search_pulls_only_matches_and_a_later_pull_gets_the_rest(server: FakeServer, jobs: str):
    first = pull("-j", jobs, "-f", "Inbox", "-s", 'SUBJECT "message 2"')
    after_search = local()
    second = pull("-j", jobs, "-f", "Inbox")
    assert [first.exit_code, after_search, second.exit_code, local()] == [0, ["Inbox/message_2.eml"], 0, ALL[:3]]


def addressed(n: int, headers: dict[str, str]) -> FakeMessage:
    lines = "".join(f"{k}: {v}\n" for k, v in headers.items())
    return FakeMessage(f"Message-ID: <{n}@x.invalid>\nDate: Tue, 1 Dec 2026 10:0{n}:00 +0000\n{lines}Subject: Message {n}\n\nBody {n}\n".encode())


@mark.parametrize("jobs", ["1", "2"])
@mark.parametrize("args, expected", [
    (["-a", "sam@x.invalid"], [1, 2, 4, 6, 7]),
    (["-a", "SAM@x.invalid", "-a", "kim@x.invalid"], [1, 2, 3, 4, 6, 7]),
    (["-a", "sam@x.invalid", "-s", 'SUBJECT "message 4"'], [4]),
    (["-a", "@y.invalid"], [8]),
])
def test_address_pulls_mail_from_to_or_delivered_to_it(server: FakeServer, jobs: str, args: list[str], expected: list[int]):
    """Delivery headers name an address that got the message by Bcc or a list; `@domain` matches any address there."""
    server.folders["Inbox"] = dict(enumerate([
        addressed(1, {"From": "pat@x.invalid", "To": "sam@x.invalid"}),
        addressed(2, {"From": "pat@x.invalid", "To": "kim@x.invalid", "Cc": "Sam <sam@x.invalid>"}),
        addressed(3, {"From": "pat@x.invalid", "To": "kim@x.invalid"}),
        addressed(4, {"From": "sam@x.invalid", "To": "pat@x.invalid"}),
        addressed(5, {"From": "pat@x.invalid", "To": "lee@x.invalid, isam@x.invalid"}),
        addressed(6, {"From": "pat@x.invalid", "To": "list@x.invalid", "Delivered-To": "sam@x.invalid"}),
        addressed(7, {"From": "pat@x.invalid", "To": "list@x.invalid", "X-Apparently-To": "sam@x.invalid via 192.0.2.1; Tue, 1 Dec 2026 10:07:00 +0000"}),
        addressed(8, {"From": "pat@y.invalid", "To": "lee@x.invalid"}),
    ], 1))
    result = pull("-j", jobs, "-f", "Inbox", *args)
    assert [result.exit_code, local()] == [0, [f"Inbox/message_{n}.eml" for n in expected]]


def test_address_gets_every_match_from_a_server_whose_search_stops_early(server: FakeServer):
    """Yahoo's SEARCH returns at most 1,000 results, without saying so."""
    server.search_limit = 1
    server.folders["Inbox"] = {n: addressed(n, {"From": "pat@x.invalid", "To": "sam@x.invalid"}) for n in (1, 2, 3)}
    result = pull("-f", "Inbox", "-a", "sam@x.invalid")
    assert [result.exit_code, local()] == [0, ["Inbox/message_1.eml", "Inbox/message_2.eml", "Inbox/message_3.eml"]]


def test_gives_up_when_the_connection_stays_down(server: FakeServer):
    server.fail_next(100)
    result = pull("-f", "Inbox", "-e", "2", "-R", "0")
    with SyncsDB(Path(".eml")) as db:
        runs = [(r.status, r.error_message) for r in db.get_recent_sync_runs()]
    assert [result.exit_code, runs, local()] == [1, [("aborted", "2 consecutive errors (connection stale)")], []]


def test_retry_fetches_what_failed(server: FakeServer):
    server.fail_next(1)
    pull("-f", "Inbox")
    before = local()
    result = pull("-f", "Inbox", "--retry")
    assert [before, result.exit_code, local()] == [ALL[1:3], 0, ALL[:3]]
