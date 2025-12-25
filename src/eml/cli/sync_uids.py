"""Sync UIDs command - reconcile local files with server UIDs."""

import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import click
from click import argument, echo, option, style
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn

from ..config import AccountConfig, find_eml_root
from ..imap import IMAPClient
from ..index import FileIndex
from ..layouts.path_template import content_hash
from ..uids import get_uids_db

from .utils import (
    err,
    get_account_any,
    get_imap_client,
    has_config,
    require_init,
)


@click.command("sync-uids")
@require_init
@option('-f', '--folder', type=str, multiple=True, help="Folder(s) to sync (default: all)")
@option('-n', '--dry-run', is_flag=True, help="Show what would be synced")
@argument('account')
def sync_uids(
    folder: tuple[str, ...],
    dry_run: bool,
    account: str,
):
    """Sync UID tracking with local files (fast, no downloads).

    Matches server UIDs to local files by Message-ID, then marks
    matching UIDs as "pulled" in uids.db. Use this to fix tracking
    after migrating from an older version.

    \b
    Examples:
      eml sync-uids mcrowley              # Sync all folders
      eml sync-uids mcrowley -f Sent      # Sync just Sent folder
      eml sync-uids mcrowley -n           # Dry run
    """
    acct = get_account_any(account)
    if not acct:
        err(f"Account '{account}' not found.")
        sys.exit(1)

    root = find_eml_root()
    if not root or not has_config(root):
        err("No eml project found. Run 'eml init' first.")
        sys.exit(1)

    # Create IMAP client
    if isinstance(acct, AccountConfig) and acct.host:
        client = IMAPClient(acct.host, acct.port)
    else:
        client = get_imap_client(acct.type)

    console = Console()
    echo(f"Account: {acct.type} ({acct.user})")
    if dry_run:
        echo(style("DRY RUN - no changes will be made", fg="yellow"))
    echo()

    try:
        client.connect(acct.user, acct.password)

        # Open index.db for local Message-IDs
        file_index = FileIndex(root / ".eml")
        file_index.connect()

        # Open uids.db
        uids_db = get_uids_db(root)
        uids_db.connect()

        # Determine folders to sync
        if folder:
            folders_to_sync = list(folder)
        else:
            folders_to_sync = []
            for flags, _, name, count in client.list_folders():
                if "\\Noselect" not in flags:
                    folders_to_sync.append(name)

        total_synced = 0
        total_already = 0

        for folder_name in folders_to_sync:
            echo(f"Folder: {folder_name}")

            # Select folder
            try:
                count, uidvalidity = client.select_folder(folder_name, readonly=True)
            except Exception as e:
                echo(style(f"  Skip: {e}", fg="yellow"))
                continue

            echo(f"  Server messages: {count:,}")

            # Get UIDs already tracked as pulled
            pulled_uids = uids_db.get_pulled_uids(account, folder_name, uidvalidity)
            echo(f"  Already tracked: {len(pulled_uids):,}")

            # Get all server UIDs (from cache or fetch)
            cached_uids = uids_db.get_server_uids(account, folder_name, uidvalidity)
            if cached_uids:
                all_uids = list(cached_uids)
                echo(f"  Using cached UIDs: {len(all_uids):,}")
            else:
                echo("  Fetching UID list...")
                uid_bytes = client.search("ALL")
                all_uids = [int(u) for u in uid_bytes]
                # Cache them
                uids_db.record_server_uids(account, folder_name, uidvalidity, [(u, None) for u in all_uids])
                uids_db.record_server_folder(account, folder_name, uidvalidity, len(all_uids))
                echo(f"  Cached {len(all_uids):,} UIDs")

            # Find UIDs not yet tracked
            untracked_uids = [u for u in all_uids if u not in pulled_uids]
            if not untracked_uids:
                echo(style("  All UIDs already tracked", fg="green"))
                continue

            echo(f"  Untracked UIDs: {len(untracked_uids):,}")

            # Get local Message-IDs for this folder
            local_message_ids = file_index.get_message_ids_for_folder(folder_name)
            echo(f"  Local Message-IDs: {len(local_message_ids):,}")

            if not local_message_ids:
                echo(style("  No local files to match", fg="yellow"))
                continue

            # Batch fetch Message-IDs from server
            echo("  Fetching Message-IDs from server...")
            with Progress(
                SpinnerColumn(),
                TextColumn("[bold blue]Fetching headers"),
                BarColumn(),
                TaskProgressColumn(),
                console=console,
                transient=True,
            ) as progress:
                task = progress.add_task("fetch", total=len(untracked_uids))

                # Fetch in batches
                uid_to_mid = {}
                batch_size = 500
                for i in range(0, len(untracked_uids), batch_size):
                    batch = untracked_uids[i:i + batch_size]
                    batch_result = client.fetch_message_ids_batch(batch)
                    uid_to_mid.update(batch_result)
                    progress.advance(task, len(batch))

            echo(f"  Got {len(uid_to_mid):,} Message-IDs")

            # Match and record
            synced = 0
            already = 0
            hash_errors = 0

            # Count matches first
            matches = [(uid, mid) for uid, mid in uid_to_mid.items()
                       if uid not in pulled_uids and mid in local_message_ids]

            if matches and not dry_run:
                echo(f"  Recording {len(matches):,} matches...")

                def hash_file(item):
                    """Read file and compute hash. Returns (uid, mid, path, hash) or None on error."""
                    uid, mid = item
                    local_path = local_message_ids.get(mid)
                    try:
                        full_path = root / local_path
                        raw = full_path.read_bytes()
                        file_hash = content_hash(raw)
                        return (uid, mid, local_path, file_hash)
                    except Exception:
                        return None

                with Progress(
                    SpinnerColumn(),
                    TextColumn("[bold blue]Syncing"),
                    BarColumn(),
                    TaskProgressColumn(),
                    console=console,
                    transient=True,
                ) as progress:
                    task = progress.add_task("sync", total=len(matches))

                    # Parallel hash computation
                    with ThreadPoolExecutor(max_workers=8) as executor:
                        futures = {executor.submit(hash_file, m): m for m in matches}
                        for future in as_completed(futures):
                            result = future.result()
                            if result is None:
                                hash_errors += 1
                            else:
                                uid, mid, local_path, file_hash = result
                                uids_db.record_pull(
                                    account=account,
                                    folder=folder_name,
                                    uidvalidity=uidvalidity,
                                    uid=uid,
                                    content_hash=file_hash,
                                    message_id=mid,
                                    local_path=local_path,
                                )
                                synced += 1
                            progress.advance(task)
            else:
                synced = len(matches)

            echo(f"  Synced: {synced:,}" + (" (dry run)" if dry_run else ""))
            if already:
                echo(f"  Already tracked: {already:,}")
            if hash_errors:
                echo(style(f"  Hash errors: {hash_errors:,}", fg="yellow"))

            total_synced += synced
            total_already += already

        echo()
        echo(style("=== Summary ===", bold=True))
        echo(f"Total synced: {total_synced:,}" + (" (dry run)" if dry_run else ""))
        if total_already:
            echo(f"Total already tracked: {total_already:,}")

        # Cleanup
        file_index.disconnect()
        uids_db.disconnect()

    except Exception as e:
        err(f"Error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        client.disconnect()
