# eml vs Other Email Tools

## Quick Comparison

| Tool | Direction | Local Format | Web UI | Search | Push to IMAP | Git-friendly |
|------|-----------|--------------|--------|--------|--------------|--------------|
| [imapsync] | IMAP→IMAP | none | ❌ | ❌ | N/A | ❌ |
| [mbsync/isync] | IMAP↔local | Maildir | ❌ | ❌ | ❌ | ⚠️ |
| [OfflineIMAP] | IMAP↔local | Maildir | ❌ | ❌ | ❌ | ⚠️ |
| [Mail-Archiver] | IMAP→DB | SQLite | ✅ | ✅ | ❌ | ❌ |
| [Piler] | MTA→archive | MySQL | ✅ | ✅ | ❌ | ❌ |
| Thunderbird | GUI | mbox | ❌ | ✅ | manual | ❌ |
| **eml** | IMAP↔local↔IMAP | .eml tree | ✅ | ✅ | ✅ | ✅ |

## Tool Summaries

### imapsync
**Best for:** One-time server-to-server migration

Direct IMAP-to-IMAP sync. No local storage—emails flow directly from source to destination server. Mature (since 2001), handles edge cases well, supports parallelism. ~6k users/month.

**Limitations:** No local archive, no browsing capability, no filtering.

### mbsync / isync
**Best for:** Local backup for use with mail clients (mutt, mu4e)

Fast (written in C), syncs IMAP to local Maildir format. Two-way sync supported. Commonly used with mutt or Emacs mail clients.

**Limitations:** Maildir format uses special filenames with flags (`:2,S` suffixes) that create noisy git diffs. No web UI. No push-to-different-server capability.

### OfflineIMAP
**Best for:** Legacy setups, Python scripting

Python-based IMAP↔Maildir sync. Older, known for memory issues with large mailboxes. Being replaced by mbsync in most setups.

**Limitations:** Same as mbsync, plus performance issues.

### Mail-Archiver
**Best for:** Self-hosted email archiving with web UI

Docker-based web app for archiving multiple accounts. Supports MBOX/EML import, folder sync, search. Stores in SQLite.

**Limitations:** No push-to-IMAP. Database storage not git-friendly.

### Piler
**Best for:** Enterprise/compliance archiving

Scalable email archiving for organizations. Integrates with MTA (mail server). Designed for legal compliance and retention policies.

**Limitations:** Enterprise-focused, complex setup. Not designed for personal use or migration.

### eml
**Best for:** Creating a publishable, version-controlled email archive

Pulls from IMAP to a tree of `.eml` files, with optional push to destination IMAP servers. Web UI for browsing and searching. Full-text search via SQLite FTS.

**Unique features:**
- **Git-friendly:** One `.eml` file per message, human-readable paths like `INBOX/2024/01/15/143022_a1b2c3d4_meeting_notes.eml`
- **Bidirectional:** Pull from source, push to one or more destinations
- **Selective sync:** Filter by folder, date, tag
- **Publishing workflow:** Designed for creating filtered, shareable views of mailboxes
- **Thread reconstruction:** Web UI shows conversation threads
- **Offline access:** Browse and search without network

## When to Use What

| Use Case | Recommended Tool |
|----------|------------------|
| Migrate Gmail → Gmail (one-time) | imapsync |
| Local backup for mutt/mu4e | mbsync |
| Enterprise compliance archiving | Piler |
| Self-hosted archive with web UI | Mail-Archiver or eml |
| **Git-tracked email archive** | eml |
| **Publish filtered mailbox view** | eml |
| **Pull → curate → push workflow** | eml |

## Architecture Comparison

```
imapsync:     Source IMAP ──────────────────────→ Dest IMAP
              (direct pipe, no local storage)

mbsync:       IMAP ←────────→ Maildir/
              (two-way sync, local mail client use)

eml:          Source IMAP ──→ .eml files ──→ Dest IMAP
                    ↓              ↓
                pull           push (selective)
                    ↓
                 Web UI + Search + Git
```

## Links

[imapsync]: https://imapsync.lamiral.info/
[mbsync/isync]: https://isync.sourceforge.io/
[OfflineIMAP]: https://www.offlineimap.org/
[Mail-Archiver]: https://github.com/s1t5/mail-archiver
[Piler]: https://www.mailpiler.org/
