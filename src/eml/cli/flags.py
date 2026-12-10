"""Flags command: carry read/starred/answered state over to messages that are already on a server."""

import sqlite3
import sys
from collections import Counter
from contextlib import closing
from pathlib import Path

import click
from click import argument, echo, option, style

from ..config import find_eml_root
from ..imap import IMAPClient, ServerMessage
from ..uids import get_uids_db

from .push import OWN_FOLDERS, PORTABLE_FLAGS, map_folder
from .utils import err, get_account_any, get_imap_client, get_storage_layout, has_config, require_init

GMAIL_FLAGS = {"\\Seen", "\\Flagged"}  # Gmail doesn't keep `\Answered`, and `\Draft` is its Drafts label


def source_flags(root: Path, account: str, dst_type: str) -> dict[str | tuple[int, str | None], set[str]]:
    """The flags each local message should have on `account`, by Message-ID or, lacking one, by (size, date).

    A message in several folders counts as read if it's read in any. Where messages with no Message-ID can't be told apart,
    only the flags they share.
    """
    layout = get_storage_layout(root)
    with get_uids_db(root) as uids_db:
        state = uids_db.get_source_state(exclude_account=account)
    flags: dict[str | tuple[int, str | None], set[str]] = {}
    with closing(sqlite3.connect(root / ".eml" / "index.db")) as conn:
        for path, message_id, content_hash, size, date in conn.execute("SELECT path, message_id, content_hash, size, date FROM files"):
            folders = {layout._extract_folder(Path(path)), *state.get(content_hash, {})}
            mine = {PORTABLE_FLAGS[f.lower()] for fs, _ in state.get(content_hash, {}).values() for f in fs if f.lower() in PORTABLE_FLAGS}
            if {map_folder(f, dst_type) for f in folders} & OWN_FOLDERS:
                mine.add("\\Seen")
            if message_id:
                flags[message_id] = flags.get(message_id, set()) | mine
            else:
                key = (size, date)
                flags[key] = flags[key] & mine if key in flags else mine
    return flags


def missing_flags(
    server: list[ServerMessage],
    wanted: dict[str | tuple[int, str | None], set[str]],
    allowed: set[str],
) -> dict[str, list[int]]:
    """UIDs on the server that lack each flag they should have."""
    missing: dict[str, list[int]] = {}
    for m in server:
        date = m.date.isoformat() if m.date else None
        for flag in sorted((wanted.get(m.message_id or (m.size, date), set()) & allowed) - set(m.flags)):
            missing.setdefault(flag, []).append(m.uid)
    return missing


@click.command(no_args_is_help=True)
@require_init
@option('-n', '--dry-run', is_flag=True, help="Show what would change")
@argument('account')
def flags(dry_run: bool, account: str):
    """Mark messages already on ACCOUNT as read, starred or answered, as they are on the server they were pulled from.

    Only adds flags, so whatever people have read or starred on ACCOUNT stays that way. Uses the state recorded by the last
    `eml pull`. `eml push` sends new messages with their flags; this is for ones pushed before it did.

    \b
    Examples:
      eml flags g -n                      # Dry run
      eml flags g
    """
    root = find_eml_root()
    acct = get_account_any(account)
    if not acct or not root or not has_config(root):
        err(f"Account '{account}' not found.")
        sys.exit(1)
    if acct.mode == "pull":
        err(f"Account '{account}' is configured as pull-only.")
        sys.exit(1)

    is_gmail = acct.type == "gmail"
    wanted = source_flags(root, account, acct.type)
    client = IMAPClient(acct.host, acct.port) if acct.host else get_imap_client(acct.type)
    try:
        client.connect(acct.user, acct.password)
        # A Gmail message has one set of flags, whatever its labels
        folders = ["[Gmail]/All Mail"] if is_gmail else [name for fs, _, name, _ in client.list_folders() if "\\Noselect" not in fs]
        totals = Counter()
        for folder in folders:
            client.select_folder(folder, readonly=dry_run)
            server = client.fetch_overview(client.search("ALL"))
            missing = missing_flags(server, wanted, GMAIL_FLAGS if is_gmail else set(PORTABLE_FLAGS.values()) - {"\\Draft"})
            echo(f"{folder}: {len(server):,} messages")
            for flag, uids in missing.items():
                totals[flag] += len(uids)
                if not dry_run:
                    client.add_flag(uids, flag)
    finally:
        client.disconnect()
    for flag, count in sorted(totals.items()):
        echo(f"{'Would set' if dry_run else 'Set'} {flag} on {count:,}")
    if not totals:
        echo(style("Nothing to change", fg="green"))
