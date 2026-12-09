"""`eml.message.parse_message` against the shared `.eml` → JSON fixtures (`eml.js/parse` runs the same cases)."""
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from eml.message import parse_message

ROOT = Path(__file__).parent.parent
SCHEMA = json.loads((ROOT / "schema" / "thread.schema.json").read_text())
MESSAGE = Draft202012Validator(
    {"$ref": "#/$defs/Message", "$defs": SCHEMA["$defs"]},
    format_checker=Draft202012Validator.FORMAT_CHECKER,
)
CASES = sorted((ROOT / "fixtures" / "eml").glob("*.eml"))


@pytest.mark.parametrize("path", CASES, ids=lambda p: p.stem)
def test_parse_matches_fixture(path: Path):
    message = parse_message(path.read_bytes(), id=path.stem)
    assert message == json.loads(path.with_suffix(".json").read_text())
    assert [e.message for e in MESSAGE.iter_errors(message)] == []


def test_missing_dates_use_the_fallback():
    raw = b"From: a@example.invalid\n\nHi\n"
    assert [
        parse_message(raw, id="x")["sentAt"],
        parse_message(raw, id="x", fallback_date="2020-01-02T03:04:05Z")["sentAt"],
    ] == ["1970-01-01T00:00:00Z", "2020-01-02T03:04:05Z"]
