"""A library install (`pip install eml-cli`, no extras) can import eml's library modules: none of them loads the
`serve` or `attachments` extras' packages until a command needs them."""
import subprocess
import sys

EXTRAS = ("fitz", "av", "PIL", "fastapi", "uvicorn", "sse_starlette", "watchfiles", "flask")


def test_library_modules_skip_extras():
    code = (
        "import sys; import eml.preview, eml.message, eml.wire, eml.index, eml.thumbnails, eml.cli; "
        f"print(sorted(m for m in {EXTRAS!r} if m in sys.modules))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "[]"
