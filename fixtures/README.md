# Fixtures

Cases shared by the Python (pytest) and TS (vitest) test suites, so the two sides can't drift apart. Keep them small: corpora and anything over ~100 MB live off-repo (the Crucial X6 or the NAS).

- `threads/*.json`: threads in the wire format (`schema/thread.schema.json`, `Thread`; TS types in `js/eml.js/src/types.ts`).
- `thread-pages/*.json`: thread-list pages (`ThreadPage`).
- `text/preview.json`: plain text → preview cases (`previewText` in TS, `eml.preview.preview_text` in Python).
- `eml/<case>.eml` → `eml/<case>.json`: raw messages and the `Message` both parsers must produce (`eml.message.parse_message`, `eml.js/parse`), with `id` = the case name.

Both suites validate every `threads/` and `thread-pages/` file against the schema.
