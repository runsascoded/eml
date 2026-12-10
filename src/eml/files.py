"""Finding the `.eml` files in a project."""
import os
from pathlib import Path, PurePath
from typing import Iterator

SKIP_DIRS = {".eml", ".git"}


def is_eml_file_name(name: str) -> bool:
    """Whether a file name is a message's: `*.eml`, except macOS's `._*` (AppleDouble) companions.

    macOS writes `._X` beside `X` on file systems that can't hold extended attributes (exFAT, some network drives).
    """
    return name.endswith(".eml") and not name.startswith("._")


def is_eml_path(rel: str | PurePath) -> bool:
    """Whether a path, relative to the project root, is a message file that `iter_eml_files` would yield."""
    *dirs, name = PurePath(rel).parts
    return is_eml_file_name(name) and not SKIP_DIRS & set(dirs)


def iter_eml_files(root: Path) -> Iterator[Path]:
    """Message files under `root`, in path order; skips `.eml/` and `.git/`."""
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
        for name in sorted(filenames):
            if is_eml_file_name(name):
                yield Path(dirpath, name)
