# Fixtures

Cases shared by the Python (pytest) and TS (vitest) test suites, so the two sides can't drift apart.

- `threads/*.json`: threads in the wire format (`schema/thread.schema.json`; TS types in `js/eml.js/src/types.ts`). Both suites validate every file here against the schema.
