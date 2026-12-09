"""`eml.preview` against `fixtures/text/{preview,body-preview}.json` (the TS `previewText` / `bodyPreview` run the same cases)."""
import json
from pathlib import Path

import pytest

from eml.preview import body_preview, own_text, preview_text

CASES = json.loads((Path(__file__).parent.parent / "fixtures" / "text" / "preview.json").read_text())


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
def test_preview(case: dict):
    assert preview_text(case["text"]) == case["preview"]
    if "own" in case:
        assert own_text(case["text"]) == case["own"]


BODY_CASES = json.loads((Path(__file__).parent.parent / "fixtures" / "text" / "body-preview.json").read_text())


@pytest.mark.parametrize("case", BODY_CASES, ids=lambda c: c["name"])
def test_body_preview(case: dict):
    assert body_preview(case["html"], case.get("text")) == case["preview"]
