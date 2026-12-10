"""Scans for `.eml` files skip what isn't a message: macOS `._*` companions (made on exFAT and network drives) and `.eml/`."""
import subprocess
from pathlib import Path

from click.testing import CliRunner
from pytest import fixture

from eml.cli import main
from eml.files import iter_eml_files
from eml.index import FileIndex
from eml.layouts import TreeLayout
from eml.web import api_fs_emails, api_fs_folders

APPLE_DOUBLE = b"\x00\x05\x16\x07\x00\x02\x00\x00Mac OS X        "


def message(n: int) -> bytes:
    return f"Message-ID: <{n}@x.invalid>\nDate: Tue, 1 Dec 2026 10:0{n}:00 +0000\nFrom: pat@x.invalid\nSubject: Message {n}\n\nBody {n}\n".encode()


@fixture
def root(tmp_path: Path, monkeypatch) -> Path:
    """Two messages, each with a `._` companion, plus a stray `.eml` file inside `.eml/`."""
    day = tmp_path / "INBOX" / "2026" / "12" / "01"
    day.mkdir(parents=True)
    for n in (1, 2):
        (day / f"{n}.eml").write_bytes(message(n))
        (day / f"._{n}.eml").write_bytes(APPLE_DOUBLE)
    (tmp_path / ".eml").mkdir()
    (tmp_path / ".eml" / "config.yaml").write_text("layout: default\n")
    (tmp_path / ".eml" / "stray.eml").write_bytes(message(3))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("EML_ROOT", str(tmp_path))
    return tmp_path


PATHS = ["INBOX/2026/12/01/1.eml", "INBOX/2026/12/01/2.eml"]


def test_iter_eml_files(root: Path):
    assert [str(p.relative_to(root)) for p in iter_eml_files(root)] == PATHS


def test_rebuild_indexes_only_messages(root: Path):
    with FileIndex(root / ".eml") as db:
        result = db.rebuild(workers=1)
        paths = sorted(r["path"] for r in db.conn.execute("SELECT path FROM files"))
    assert [result, paths] == [(2, 0, 0), PATHS]


def test_update_skips_untracked_companions(root: Path):
    def git(*args: str):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@x.invalid", *args], cwd=root, check=True, capture_output=True)

    git("init")
    git("add", PATHS[0])
    git("commit", "-m", "1")
    with FileIndex(root / ".eml") as db:
        db.rebuild(workers=1)
        db.conn.execute("DELETE FROM files WHERE path = ?", (PATHS[1],))
        result = db.update()
        paths = sorted(r["path"] for r in db.conn.execute("SELECT path FROM files"))
    assert [result, paths] == [(1, 0, 0), PATHS]


def test_tree_layout_without_an_index(root: Path):
    layout = TreeLayout(root)
    assert [
        layout.count(),
        layout.folders(),
        sorted(m.subject for m in layout.iter_messages()),
        sorted(m.subject for m in layout.iter_messages(folder="INBOX")),
        sorted(str(p.relative_to(root)) for p in layout._build_index()[1].values()),
    ] == [2, ["INBOX"], ["Message 1", "Message 2"], ["Message 1", "Message 2"], PATHS]


def test_web_folder_listing(root: Path):
    assert [
        api_fs_folders(),
        [e["path"] for e in api_fs_emails("_", "INBOX", sort="name")["emails"]],
    ] == [
        {"folders": [{"account": "_", "folder": "INBOX", "path": "INBOX", "eml_count": 2}]},
        PATHS,
    ]


def test_convert_counts_only_messages(root: Path):
    with FileIndex(root / ".eml") as db:
        db.rebuild(workers=1)
    result = CliRunner().invoke(main, ["convert", "flat"])
    flat = sorted(p.name.split("_", 1)[1] for p in (root / "INBOX").glob("*.eml"))
    assert [result.exit_code, flat] == [0, ["message_1.eml", "message_2.eml"]]


def test_convert_delete_old_keeps_the_converted_files(root: Path):
    (root / ".eml" / "config.yaml").write_text("layout: daily\n")
    with FileIndex(root / ".eml") as db:
        db.rebuild(workers=1)
    result = CliRunner().invoke(main, ["convert", "--delete-old", "flat"])
    assert [result.exit_code, sorted(m.subject for m in TreeLayout(root, "flat").iter_messages()), [p for p in PATHS if (root / p).exists()]] == [
        0, ["Message 1", "Message 2"], [],
    ]
