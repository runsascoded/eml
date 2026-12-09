"""The wire format's JSON Schema, checked against the shared fixtures (the TS suite runs the same checks)."""
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

ROOT = Path(__file__).parent.parent
SCHEMA = json.loads((ROOT / "schema" / "thread.schema.json").read_text())
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=Draft202012Validator.FORMAT_CHECKER)
PAGE_VALIDATOR = Draft202012Validator(
    {"$ref": "#/$defs/ThreadPage", "$defs": SCHEMA["$defs"]},
    format_checker=Draft202012Validator.FORMAT_CHECKER,
)
FIXTURES = sorted((ROOT / "fixtures" / "threads").glob("*.json"))
PAGES = sorted((ROOT / "fixtures" / "thread-pages").glob("*.json"))


def errors(thread: dict) -> list[tuple[list, str]]:
    return [(list(e.absolute_path), e.message) for e in VALIDATOR.iter_errors(thread)]


def fixture(name: str) -> dict:
    return json.loads((ROOT / "fixtures" / "threads" / name).read_text())


def test_schema_is_valid():
    Draft202012Validator.check_schema(SCHEMA)


@pytest.mark.parametrize("path", FIXTURES, ids=lambda p: p.name)
def test_fixture_matches_schema(path: Path):
    assert errors(json.loads(path.read_text())) == []


@pytest.mark.parametrize("path", PAGES, ids=lambda p: p.name)
def test_page_matches_schema(path: Path):
    assert [e.message for e in PAGE_VALIDATOR.iter_errors(json.loads(path.read_text()))] == []


def test_missing_sender_is_rejected():
    thread = fixture("forward-then-reply.json")
    del thread["messages"][0]["from"]
    assert errors(thread) == [(["messages", 0], "'from' is a required property")]


def test_non_iso_date_is_rejected():
    thread = fixture("forward-then-reply.json")
    thread["messages"][1]["sentAt"] = "yesterday"
    assert errors(thread) == [(["messages", 1, "sentAt"], "'yesterday' is not a 'date-time'")]
