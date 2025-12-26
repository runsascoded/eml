# eml – Git for email

Clone a mailbox:
```bash
eml init
eml account add gmail user@gmail.com -p "$APP_PSWD"
eml pull gmail
tree

```

**The hacker's mailbox.** Direct control over your email as files.

```
Source IMAP → pull → .eml files (git-tracked) → push → Destination IMAP
                          ↓
                    browse / search / edit
```

## Why eml?

Email is one of the most important records of our digital lives, yet we access it through opaque interfaces that hide the underlying data. **eml** gives you direct, filesystem-level access to your mailbox:

- **Your emails as files** — One `.eml` file per message, organized in human-readable directory trees
- **Version controlled** — Git-track your archive, see diffs, branch for experiments
- **Bidirectional sync** — Pull from source servers, push to destinations
- **Hackable** — Edit messages directly, script with standard Unix tools, build workflows

### The Pull → Edit → Push Workflow

```bash
# Pull from source
eml pull gmail-old

# Your emails are now files you can manipulate:
# - Remove a too-large attachment, replace with a link
# - Fix encoding issues in old messages
# - Redact sensitive content before sharing
# - Merge mailboxes from multiple sources

# Push to destination
eml push gmail-new
```

### Example: Shrink a Large Attachment

```bash
# Find the offending message
eml ls "video from vacation"

# It's a file - edit it directly
vim INBOX/2023/06/15/vacation_video.eml
# Extract attachment, transcode to smaller size, update the message

# Or script it
python scripts/shrink_attachments.py --max-size 10MB

# Push the fixed version
eml push destination -f INBOX
```

## Prior Art

| Tool | What it does | Limitation |
|------|--------------|------------|
| [imapsync] | Direct IMAP→IMAP migration | No local copy, no editing |
| [mbsync] | IMAP↔Maildir sync | Maildir format not git-friendly |
| [Mail-Archiver] | Web-based archive | No push capability |

**eml** fills the gap: a git-friendly local format with bidirectional IMAP sync.

See [docs/comparison.md](docs/comparison.md) for detailed comparison.

[imapsync]: https://imapsync.lamiral.info/
[mbsync]: https://isync.sourceforge.io/
[Mail-Archiver]: https://github.com/s1t5/mail-archiver

## Quick Start

```bash
# Install
pip install eml-cli  # or: uv add eml-cli

# Initialize a project
mkdir my-archive && cd my-archive
eml init

# Add accounts
eml account add -t gmail source user@gmail.com
eml account add -t gmail dest other@gmail.com

# Pull emails
eml pull source

# Browse with web UI
eml serve  # → http://localhost:5000

# Push to destination
eml push dest
```

## Features

### Git-Friendly Storage

Emails stored as individual `.eml` files with readable paths:

```
INBOX/
  2024/
    12/
      15/
        143022_a1b2c3d4_meeting_notes.eml
        091534_b2c3d4e5_project_update.eml
Sent/
  2024/
    12/
      ...
```

Configurable path templates:

```bash
eml init -L default   # $folder/$yyyy/$mm/$dd/${hhmmss}_${sha8}_${subj}.eml
eml init -L monthly   # $folder/$yyyy/$mm/${sha8}_${subj}.eml
eml init -L flat      # $folder/${sha8}_${subj}.eml
```

### Web UI

Browse and search your archive:

```bash
eml serve
```

- Full-text search (SQLite FTS)
- Thread reconstruction
- Folder navigation
- Real-time sync progress

### Incremental Sync

Tracks sync state to avoid re-downloading:

```bash
eml pull source           # First run: downloads everything
eml pull source           # Later: only new messages
eml pull source --full    # Force re-check all UIDs
```

### Per-Folder Progress

See progress for each folder during sync:

```
Folder: INBOX
  Messages: 15,432
  To push: 5,123 (estimated)
⠙ INBOX ━━━━━━━━━━━╸━━━━━━  45% 2,305/5,123 12:34 ETA 15:21

Folder: Sent → [Gmail]/Sent Mail
  Messages: 8,721
  ...
```

### Concurrent Operations

Run pull and push simultaneously in the same worktree:

```bash
# Terminal 1
eml pull source

# Terminal 2 (at the same time)
eml push dest
```

## Commands

| Command | Alias | Description |
|---------|-------|-------------|
| `eml init` | `i` | Initialize project |
| `eml account add` | `a a` | Add IMAP account |
| `eml account ls` | `a l` | List accounts |
| `eml folders` | `f` | List IMAP folders |
| `eml pull` | `p` | Pull from IMAP to local |
| `eml push` | `ps` | Push from local to IMAP |
| `eml ls` | | List/search local messages |
| `eml serve` | `s` | Start web UI |
| `eml stats` | `st` | Show statistics |
| `eml status` | | Show sync progress |
| `eml convert` | `cv` | Convert between layouts |
| `eml index` | | Rebuild search index |
| `eml sync-uids` | | Reconcile UIDs with local files |

### Pull Options

```bash
eml pull <account>          # Pull all folders
eml pull <account> -f INBOX # Pull specific folder(s)
eml pull <account> -l 100   # Limit to 100 messages
eml pull <account> -n       # Dry run
eml pull <account> --full   # Ignore cached UIDs, re-check all
eml pull <account> --retry  # Retry previously failed UIDs
```

### Push Options

```bash
eml push <account>              # Push all folders (preserving structure)
eml push <account> -f Archive   # Push all to single folder
eml push <account> -F Sent      # Push only from Sent folder
eml push <account> -d 1         # 1 second delay (rate limiting)
eml push <account> -n           # Dry run
```

## Project Structure

```
my-archive/
├── .eml/
│   ├── config.yaml          # Accounts, layout settings
│   ├── index.db             # Message index (SQLite FTS)
│   ├── uids.db              # UID tracking per folder
│   ├── syncs.db             # Sync history, pushed IDs
│   └── sync-state/          # UIDVALIDITY tracking
├── INBOX/
│   └── 2024/12/15/*.eml
├── Sent/
│   └── ...
└── .git/                    # Optional: version control
```

## Configuration

### Account Types

```bash
# Gmail (uses imap.gmail.com, requires app password)
eml account add -t gmail myaccount user@gmail.com

# Generic IMAP
eml account add -t imap myaccount user@example.com -H imap.example.com

# Zoho
eml account add -t zoho myaccount user@zoho.com
```

### Path Template Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `$folder` | IMAP folder | `INBOX`, `Sent` |
| `$yyyy`, `$mm`, `$dd` | Date | `2024`, `12`, `15` |
| `$hh`, `$MM`, `$ss` | Time | `14`, `30`, `22` |
| `$hhmmss` | Combined time | `143022` |
| `$sha8` | Content hash (8 chars) | `a1b2c3d4` |
| `$subj` | Sanitized subject | `meeting_notes` |
| `$from` | Sanitized sender | `john_smith` |

## Use Cases

### Email Migration

```bash
# Pull from old account
eml pull old-gmail

# Push to new account
eml push new-gmail
```

### Archival with Version Control

```bash
eml init && git init
eml pull work-email
git add -A && git commit -m "Initial archive"

# Later...
eml pull work-email
git add -A && git commit -m "Weekly sync"
```

### Publishing a Filtered Mailbox

```bash
# Pull everything
eml pull source

# Remove sensitive messages (they're just files)
rm -rf INBOX/2023/*/secret_*

# Push curated subset to public archive
eml push public-archive
```

### Merging Multiple Accounts

```bash
# In same directory, pull from multiple sources
eml pull account1
eml pull account2
eml pull account3

# Push combined archive to destination
eml push combined
```

### Extract Business Email from Personal

```bash
# Pull from overloaded personal Gmail
eml pull personal-gmail

# Filter to just HOA-related emails (they're files - use any tool)
mkdir hoa-archive && cd hoa-archive
eml init
# Copy only emails to/from the HOA mailing list
grep -l "hoa-board@googlegroups.com" ../personal/INBOX/**/*.eml | \
  xargs -I {} cp {} INBOX/

# Push to dedicated business mailbox
eml push hoa-zoho
```

## Technical Details

### Deduplication

Messages are deduplicated by content hash (SHA-256). Even if the same email exists in multiple IMAP folders, it's stored once locally.

### UIDVALIDITY Handling

IMAP UIDs can be invalidated when servers reorganize. eml tracks UIDVALIDITY per folder and detects when UIDs are no longer valid.

### Thread Reconstruction

The web UI reconstructs email threads using `In-Reply-To` and `References` headers, even across folders.

## Development

```bash
git clone https://github.com/your/eml
cd eml
uv sync
pytest tests/
```

## License

MIT
