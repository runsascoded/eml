"""The full-text index survives schema upgrades: a recreated FTS table is repopulated, not left empty."""
from pathlib import Path
from sqlite3 import DatabaseError

from eml.index import FileIndex

MESSAGE = b"""Message-ID: <a@x.invalid>
Date: Tue, 1 Dec 2026 10:00:00 +0000
From: Pat Board <pat@example.invalid>
Subject: Elevator inspection

The elevator passed.
"""
OLD_FTS = """
DROP TRIGGER IF EXISTS files_ai;
DROP TRIGGER IF EXISTS files_ad;
DROP TRIGGER IF EXISTS files_au;
DROP TABLE files_fts;
CREATE VIRTUAL TABLE files_fts USING fts5(message_id, subject, body_text, from_addr, to_addr, content='files', content_rowid='id');
INSERT INTO files_fts(files_fts) VALUES('rebuild');
"""


def project(tmp_path: Path) -> Path:
    (tmp_path / ".eml").mkdir()
    (tmp_path / "INBOX").mkdir()
    (tmp_path / "INBOX" / "a.eml").write_bytes(MESSAGE)
    with FileIndex(tmp_path / ".eml") as db:
        db.rebuild(workers=1)
    return tmp_path / ".eml"


def subjects(db: FileIndex, query: str) -> list[str]:
    return [f.subject for f in db.search(query)]


def test_outdated_fts_table_is_recreated_populated(tmp_path: Path):
    eml_dir = project(tmp_path)
    with FileIndex(eml_dir) as db:
        db.conn.executescript(OLD_FTS)
        before = subjects(db, '"elevator"')
    with FileIndex(eml_dir) as db:
        assert [before, subjects(db, '"elevator"')] == [["Elevator inspection"], ["Elevator inspection"]]


def test_rebuild_fts_fills_an_empty_index(tmp_path: Path):
    eml_dir = project(tmp_path)
    with FileIndex(eml_dir) as db:
        db.conn.execute("INSERT INTO files_fts(files_fts) VALUES('delete-all')")
        db.conn.commit()
        emptied = subjects(db, '"elevator"')
        count = db.rebuild_fts()
        assert [emptied, count, subjects(db, '"elevator"')] == [[], 1, ["Elevator inspection"]]


def fts_is_consistent(db: FileIndex) -> bool:
    try:
        db.conn.execute("INSERT INTO files_fts(files_fts, rank) VALUES('integrity-check', 1)")
        return True
    except DatabaseError:
        return False


def test_reindexing_a_changed_file_replaces_its_text(tmp_path: Path):
    eml_dir = project(tmp_path)
    path = tmp_path / "INBOX" / "a.eml"
    with FileIndex(eml_dir) as db:
        path.write_bytes(MESSAGE.replace(b"levator", b"scalator"))
        db._index_file(path)
        assert [subjects(db, '"elevator"'), subjects(db, '"escalator"'), db.file_count(), fts_is_consistent(db)] == [
            [], ["Escalator inspection"], 1, True,
        ]


def test_rebuild_recovers_from_an_inconsistent_fts_index(tmp_path: Path):
    eml_dir = project(tmp_path)
    with FileIndex(eml_dir) as db:
        db.conn.execute("INSERT INTO files_fts(files_fts) VALUES('delete-all')")
        db.conn.commit()
        before = fts_is_consistent(db)
        result = db.rebuild(workers=1)
        assert [before, result, subjects(db, '"elevator"'), fts_is_consistent(db)] == [False, (1, 0, 0), ["Elevator inspection"], True]
