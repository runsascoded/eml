# eml - Email Migration Tool

## Project Overview

CLI tool for migrating emails between IMAP servers via local `.eml` file storage.

## Architecture

```
Source IMAP → pull → .eml files (or sqlite) → push → Destination IMAP
```

Project structure:
- `.eml/config.yaml` - accounts, credentials, layout setting
- `.eml/index.db` - file index (derived, rebuilt via `eml index`)
- `.eml/uids.db` - UID tracking (derived, rebuilt via `eml rebuild-uids`)
- `.eml/syncs.db` - sync run history, progress, pushed Message-IDs, and pending retries
- `INBOX/*.eml`, `Sent/*.eml`, etc. (tree layouts) or `.eml/msgs.db` (sqlite)

## Key Files

- `src/eml/cli.py` - Click CLI with command aliases
- `src/eml/config.py` - Config/state via YAML files
- `src/eml/layouts/` - `StorageLayout` protocol, `TreeLayout`, `SqliteLayout`
- `src/eml/layouts/path_template.py` - `PathTemplate` for flexible file paths
- `src/eml/imap.py` - `GmailClient`, `ZohoClient`, `IMAPClient`
- `src/eml/files.py` - `iter_eml_files`: the one way to scan for messages (skips macOS `._*` companions, `.eml/`, `.git/`)
- `src/eml/cli/flags.py` - `eml flags`: read/starred state for messages already pushed (`push` sends it with new ones)
- `src/eml/web.py` - FastAPI backend (`eml web`); wire-format routes `/api/threads`, `/api/threads/{slug}`, `/api/messages/{id}` (+ `/thread`)
- `src/eml/wire.py` - index rows / `.eml` files → wire format; `src/eml/message.py` - MIME → `Message` (twin of `eml.js/parse`); `src/eml/preview.py` - previews (twin of `previewText`)
- `ui/` - React frontend (Vite, TypeScript); consumes `eml.js` via `workspace:*`. Routes: `/thread/<slug>` (`<Thread>`), `/threads?q=` (`<ThreadList>`), `/m/<id>` permalinks. `EML_API=http://127.0.0.1:<port>` points its `/api` proxy elsewhere (8765 may be taken)
- `js/eml.js/` - npm `eml.js`: core (`.`/`./core`), `./react`, `./react/styles.css`, `./parse`. Built to the `dist/eml.js` branch by npm-dist (`.github/workflows/build-dist.yml`)
- `schema/thread.schema.json` - the thread wire format (JSON Schema); `fixtures/` - cases both test suites run
- `specs/toolkit.md` - the plan for the toolkit (Python + `eml.js`): a board mail archive (380NWK) and provider-to-provider migrations

## Workspace

A polyglot monorepo: the Python package (PyPI `eml-cli`, import/CLI `eml`) at the root, and a pnpm workspace (`pnpm-workspace.yaml`: `js/*`, `ui`).

Python extras: the base install is the CLI and library (`eml.preview`, `eml.message`, `eml.wire`, …); `[serve]` adds `eml web` (FastAPI, uvicorn), `[attachments]` adds thumbnails and PDF text in the search index (av, PyMuPDF, Pillow); `[all]` both. The dev group includes `eml-cli[all]`, so `uv sync` installs everything here. Import the extras' packages lazily, inside what needs them (`tests/test_imports.py` checks). Run `pnpm install` at the root; `pnpm -r typecheck`, `pnpm -r test`. Message content is rendered as sent, never redacted: hosts decide which messages to serve.

## Command Aliases

| Alias | Command |
|-------|---------|
| `i` | `init` |
| `a` | `account` (`a a`=add, `a l`=ls, `a r`=rename) |
| `cv` | `convert` |
| `f` | `folders` |
| `p` | `pull` |
| `ps` | `push` |
| `st` | `stats` |
| `s` | `serve` |

## Storage Layouts

Path templates with `$var` / `${var}` interpolation:

| Preset | Template |
|--------|----------|
| `default` | `$folder/$yyyy/$mm/$dd/${hhmmss}_${sha8}_${subj}.eml` |
| `monthly` | `$folder/$yyyy/$mm/${sha8}_${subj}.eml` |
| `flat` | `$folder/${sha8}_${subj}.eml` |
| `daily` | `$folder/$yyyy/$mm/$dd/${sha8}_${subj}.eml` |
| `sqlite` | `.eml/msgs.db` |

Legacy `tree:*` names still work (`tree:month` → `monthly`).

### Template Variables

- Date: `$yyyy`, `$mm`, `$dd`, `$hh`, `$MM`, `$ss`, `$hhmmss`
- Content: `$sha`, `$sha8`, `$sha16` (content hash)
- Metadata: `$folder`, `$subj`, `$subj20`, `$from`, `$uid`

## Common Patterns

- `has_config()` / `get_storage_layout()` for project detection
- `StorageLayout` protocol: `iter_messages()`, `add_message()`, `has_message()`, `has_content()`
- `PathTemplate` for path generation from message metadata
- Account names support `/` for namespacing (e.g., `y/user`, `g/user`)
- `@require_init` decorator for commands needing `.eml/`

## Testing

`tests/fake_imap.py` is an in-memory IMAP server, and `tests/project.py` a project that pushes to it; `tests/test_imap_e2e.py` needs GreenMail (skipped if it's not running).

```bash
pytest tests/ -v                # run all tests

# Manual testing
eml init
eml init -L flat
eml init -L sqlite
eml a a -t imap y/user user@example.com -H imap.example.com
eml a a -t gmail g/user user@gmail.com
eml p g/user -f INBOX -l 10
eml ls
eml ps y/user -n
eml cv flat
```
