"""Push command for uploading emails to IMAP."""

import atexit
import imaplib
import sys
import time

import click
from click import argument, echo, option, style
from rich.console import Console
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)

from ..config import AccountConfig, find_eml_root, load_config
from ..imap import IMAPClient, quote_folder
from ..storage import MessageStorage, get_msgs_db_path
from ..syncs import SyncsDB

from .utils import (
    clear_sync_status,
    err,
    get_account_any,
    get_imap_client,
    get_storage_layout,
    has_config,
    log_pushed_message,
    read_sync_status,
    require_init,
    tag_option,
    update_sync_progress,
    write_sync_status,
)


# Folder name mappings for different IMAP providers
GMAIL_FOLDER_MAP = {
    "Inbox": "INBOX",
    "Sent": "[Gmail]/Sent Mail",
    "Draft": "[Gmail]/Drafts",
    "Drafts": "[Gmail]/Drafts",
    "Trash": "[Gmail]/Trash",
    "Spam": "[Gmail]/Spam",
    "Archive": "[Gmail]/All Mail",
}

ZOHO_FOLDER_MAP = {
    "INBOX": "Inbox",
    "[Gmail]/Sent Mail": "Sent",
    "[Gmail]/Drafts": "Draft",
    "[Gmail]/Trash": "Trash",
    "[Gmail]/Spam": "Bulk",
}


def map_folder(src_folder: str, dst_type: str) -> str:
    """Map source folder name to destination folder name based on provider."""
    if dst_type == "gmail":
        return GMAIL_FOLDER_MAP.get(src_folder, src_folder)
    elif dst_type == "zoho":
        return ZOHO_FOLDER_MAP.get(src_folder, src_folder)
    # For generic IMAP, just use as-is
    return src_folder


@click.command(no_args_is_help=True)
@require_init
@option('-A', '--allow-missing-dates', is_flag=True, help="Allow pushing emails without parseable dates (uses current time)")
@option('-b', '--batch', 'checkpoint_interval', default=100, help="Mark progress every N messages")
@option('-d', '--delay', type=float, default=0, help="Delay between messages (seconds)")
@option('-e', '--max-errors', default=10, help="Abort after N consecutive errors")
@option('-f', '--folder', help="Push all to single destination folder (disables folder preservation)")
@option('-F', '--source-folder', help="Only push messages from this source folder")
@option('-l', '--limit', type=int, help="Max emails to push")
@option('-n', '--dry-run', is_flag=True, help="Show what would be pushed")
@option('-p', '--password', help="IMAP password (overrides account)")
@option('-S', '--max-size', type=int, default=25, help="Skip messages larger than N MB")
@tag_option
@option('-u', '--user', help="IMAP username (overrides account)")
@option('-v', '--verbose', is_flag=True, help="Show each message")
@argument('account')
def push(
    allow_missing_dates: bool,
    checkpoint_interval: int,
    delay: float,
    max_errors: int,
    folder: str | None,
    source_folder: str | None,
    limit: int | None,
    dry_run: bool,
    password: str | None,
    max_size: int,
    tag: str | None,
    user: str | None,
    verbose: bool,
    account: str,
):
    """Push emails from local storage to IMAP destination.

    By default, preserves source folder structure (Inbox→INBOX, Sent→[Gmail]/Sent Mail).
    Use -f to push all messages to a single destination folder.

    \b
    Examples:
      eml push g                          # Push preserving folders
      eml push g -f INBOX                 # Push all to single folder
      eml push g -F Sent                  # Push only Sent folder (→ [Gmail]/Sent Mail)
      eml ps zoho -n                      # Dry run
      eml push zoho -l 10 -v              # Push 10, verbose
    """
    # Look up account
    acct = get_account_any(account)
    if not acct:
        err(f"Account '{account}' not found.")
        err("  eml account add g/user gmail user@example.com")
        sys.exit(1)

    dst_type = acct.type
    dst_user = user or acct.user
    dst_password = password or acct.password
    single_folder = folder  # If set, push all to this folder (disables preservation)
    preserve_folders = single_folder is None

    # Check for config
    root = find_eml_root()
    has_cfg = root and has_config(root)

    echo(f"Destination: {dst_type} ({dst_user})")
    if preserve_folders:
        echo("Folder: (preserving source folders)")
    else:
        echo(f"Folder: {single_folder}")
    if source_folder:
        echo(f"Source filter: {source_folder}")
    if has_cfg:
        echo(f"Layout: {load_config(root).layout}")
    if dry_run:
        echo(style("DRY RUN - no changes will be made", fg="yellow"))
    echo()

    client = None
    layout = None
    storage = None
    console = Console()
    syncs_db = None
    try:
        if has_cfg:
            # Initialize syncs_db for pushed tracking
            syncs_db = SyncsDB(root / ".eml")
            syncs_db.connect()

            # Migrate legacy pushed/*.txt files if present
            migrated = syncs_db.migrate_pushed_txt(root)
            if migrated:
                for acct_name, cnt in migrated.items():
                    echo(f"Migrated {cnt:,} pushed IDs from {acct_name}.txt to syncs.db")

            layout = get_storage_layout(root)

            # For preserve_folders mode, we need to check pushed status per-folder
            # For single-folder mode, we check against the destination folder
            if preserve_folders:
                # We'll check per-message with is_pushed() during iteration
                pushed_set = set()
            else:
                pushed_set = syncs_db.get_pushed_ids(account, single_folder)

            # Fast count of total messages (doesn't read file contents)
            with console.status("[bold blue]Counting messages...") as status:
                if source_folder:
                    total_count = layout.count(folder=source_folder) if hasattr(layout, 'count') else 0
                else:
                    total_count = layout.count() if hasattr(layout, 'count') else 0

            echo(f"Messages in storage: {total_count:,}")

            # Create iterator for unpushed messages (lazy - loads one at a time)
            def iter_unpushed():
                count = 0
                for msg in layout.iter_messages(folder=source_folder):
                    # Check if already pushed
                    if preserve_folders:
                        # Check if pushed to the mapped destination folder
                        dst = map_folder(msg.folder, dst_type)
                        if syncs_db.is_pushed(msg.message_id, account, dst):
                            continue
                    else:
                        if msg.message_id in pushed_set:
                            continue

                    if limit and count >= limit:
                        return
                    yield msg
                    count += 1

            if preserve_folders:
                # For preserve_folders, we need to check each message's folder mapping
                # Use total_count as upper bound, actual count determined during iteration
                if dry_run:
                    # Count unpushed for dry run display
                    with console.status("[bold blue]Checking folder status...") as status:
                        unpushed_list = list(iter_unpushed())
                    total = len(unpushed_list)
                    echo(f"To push: {total:,}")
                    echo()
                    if total == 0:
                        echo("Nothing to push (all messages already in correct folders).")
                        return
                    echo(f"Would push {total:,} messages to their destination folders")
                    return
                else:
                    total = min(total_count, limit) if limit else total_count
                    echo(f"To push: up to {total:,} (checking per-folder status)")
                    echo()
            else:
                # For single-folder mode, we can estimate from pushed_set
                already_pushed_count = len(pushed_set)
                echo(f"Already pushed to {single_folder}: {already_pushed_count:,}")
                estimated_unpushed = max(0, total_count - already_pushed_count)
                total = min(estimated_unpushed, limit) if limit else estimated_unpushed

                echo(f"To push: ~{total:,} (estimated)")
                echo()

                if total == 0:
                    echo("Nothing to push (all messages already pushed).")
                    return

                # For dry run, skip iteration (which loads each file)
                if dry_run:
                    echo(f"Would push ~{total:,} messages to {single_folder}")
                    return

            unpushed_iter = iter_unpushed()
        else:
            # Legacy: use SQL storage (doesn't support preserve_folders)
            if preserve_folders:
                err("Folder preservation requires tree layout, not SQLite storage.")
                err("Use: eml convert <layout>")
                sys.exit(1)
            msgs_path = get_msgs_db_path()
            storage = MessageStorage(msgs_path)
            storage.connect()
            total_count = storage.count(tag=tag)
            already_pushed_count = storage.count_pushed(dst_type, dst_user, single_folder)
            unpushed = list(storage.iter_unpushed(dst_type, dst_user, single_folder, tag=tag))

            if limit:
                unpushed = unpushed[:limit]

            echo(f"Messages in storage: {total_count:,}")
            echo(f"Already pushed to destination: {already_pushed_count:,}")
            echo(f"To push: {len(unpushed):,}")
            echo()

            if not unpushed:
                echo("Nothing to push.")
                return

            unpushed_iter = iter(unpushed)
            total = len(unpushed)

        # Create IMAP client
        if has_cfg and isinstance(acct, AccountConfig) and acct.host:
            client = IMAPClient(acct.host, acct.port)
        else:
            client = get_imap_client(dst_type)

        # Track which folders we've created (to avoid repeated create_folder calls)
        created_folders = set()

        if not dry_run:
            client.connect(dst_user, dst_password)
            # For single-folder mode, create the folder upfront
            if not preserve_folders and hasattr(client, 'create_folder'):
                client.create_folder(single_folder)
                created_folders.add(single_folder)

        pushed = 0
        failed = 0
        skipped = 0
        consecutive_errors = 0
        aborted = False
        errors = []
        max_size_bytes = max_size * 1024 * 1024

        # Check if another sync is already running in this worktree
        if has_cfg and not dry_run:
            existing = read_sync_status(root)
            if existing:
                pid = existing.get("pid")
                op = existing.get("operation", "sync")
                acct_name = existing.get("account", "?")
                fldr = existing.get("folder", "?")
                err(f"Another {op} is already running: {acct_name}/{fldr} [PID {pid}]")
                err(f"Wait for it to finish or kill it with: kill {pid}")
                sys.exit(1)

        # Write push status file (for `eml status` to read)
        if has_cfg and not dry_run:
            folder_desc = "(preserving folders)" if preserve_folders else single_folder
            write_sync_status("push", account, folder_desc, total, 0, root)
            atexit.register(clear_sync_status, root)

        # Start sync run in syncs.db (for dashboard history)
        run_id = None
        if has_cfg and not dry_run:
            # syncs_db already initialized above for pushed tracking
            run_id = syncs_db.start_sync_run("push", account, folder_desc, total)

        def print_result(status: str, subj: str, detail: str | None = None):
            """Print a result line (scrollable) above the progress bar."""
            if status == "ok":
                console.print(f"  [green]✓[/] {subj}")
            elif status == "dry":
                console.print(f"  [dim]○ {subj}[/]")
            elif status == "skip":
                msg = f"  [yellow]⊘[/] {subj}"
                if detail:
                    msg += f" [dim yellow]({detail})[/]"
                console.print(msg)
            else:
                msg = f"  [red]✗[/] {subj}"
                if verbose and detail:
                    msg += f" [dim red]: {detail[:60]}[/]"
                console.print(msg)

        with Progress(
            SpinnerColumn(),
            TextColumn("[bold blue]Pushing"),
            BarColumn(),
            TaskProgressColumn(),
            TextColumn("{task.completed}/{task.total}"),
            TimeElapsedColumn(),
            TextColumn("ETA"),
            TimeRemainingColumn(),
            console=console,
        ) as progress:
            task = progress.add_task("push", total=total)

            for msg_idx, msg in enumerate(unpushed_iter):
                subj = (msg.subject or "(no subject)")[:60]
                msg_size = len(msg.raw)

                # Skip oversized messages
                if msg_size > max_size_bytes:
                    size_mb = msg_size / 1024 / 1024
                    skipped += 1
                    if syncs_db and run_id:
                        syncs_db.record_message(
                            run_id, msg_idx, "skipped",
                            error=f"Size {size_mb:.1f}MB > {max_size}MB",
                            message_id=msg.message_id,
                        )
                    if verbose:
                        print_result("skip", subj, f"{size_mb:.1f}MB > {max_size}MB")
                    progress.advance(task)
                    continue

                # Check for missing date (would cause email to get current timestamp)
                if msg.date is None and not allow_missing_dates:
                    failed += 1
                    consecutive_errors += 1
                    path_info = f" ({msg.path})" if hasattr(msg, 'path') and msg.path else ""
                    err_msg = f"No parseable date in headers{path_info}. Use -A/--allow-missing-dates to push anyway."
                    errors.append((msg, err_msg))
                    if syncs_db and run_id:
                        syncs_db.record_message(
                            run_id, msg_idx, "failed",
                            error="No parseable date",
                            message_id=msg.message_id,
                        )
                    if verbose:
                        print_result("fail", subj, "no date")
                    progress.advance(task)
                    continue

                # Determine destination folder
                if preserve_folders:
                    actual_dst = map_folder(msg.folder, dst_type)
                else:
                    actual_dst = single_folder

                if dry_run:
                    if verbose:
                        print_result("dry", subj)
                    pushed += 1
                else:
                    try:
                        # Create folder if we haven't already
                        if actual_dst not in created_folders and hasattr(client, 'create_folder'):
                            client.create_folder(actual_dst)
                            created_folders.add(actual_dst)

                        # Quote folder name for IMAP (handles spaces/special chars)
                        quoted_dst = quote_folder(actual_dst)
                        success = client.conn.append(
                            quoted_dst,
                            None,
                            imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                            msg.raw,
                        )
                        if success[0] == "OK":
                            if has_cfg:
                                syncs_db.mark_pushed(msg.message_id, account, actual_dst)
                                # Log for "Last 10 uploaded" feature
                                log_pushed_message(account, msg.message_id, str(msg.path) if hasattr(msg, 'path') else None, msg.subject, root)
                            else:
                                storage.mark_pushed(msg.message_id, dst_type, dst_user, actual_dst)
                            pushed += 1
                            consecutive_errors = 0
                            if syncs_db and run_id:
                                # Store relative path for index.db lookup compatibility
                                rel_path = None
                                if hasattr(msg, 'path') and msg.path:
                                    try:
                                        rel_path = str(msg.path.relative_to(root))
                                    except ValueError:
                                        rel_path = str(msg.path)
                                syncs_db.record_message(
                                    run_id, msg_idx, "pushed",
                                    path=rel_path,
                                    message_id=msg.message_id,
                                )
                            if verbose:
                                print_result("ok", subj)
                        else:
                            failed += 1
                            consecutive_errors += 1
                            err_msg = f"IMAP returned: {success}"
                            errors.append((msg, err_msg))
                            if syncs_db and run_id:
                                syncs_db.record_message(
                                    run_id, msg_idx, "failed",
                                    error=err_msg,
                                    message_id=msg.message_id,
                                )
                            if verbose:
                                print_result("fail", subj, err_msg)
                    except Exception as e:
                        failed += 1
                        consecutive_errors += 1
                        errors.append((msg, str(e)))
                        if syncs_db and run_id:
                            syncs_db.record_message(
                                run_id, msg_idx, "failed",
                                error=str(e),
                                message_id=msg.message_id,
                            )
                        if verbose:
                            print_result("fail", subj, str(e))

                progress.advance(task)

                # Update sync status for real-time progress
                if has_cfg and not dry_run:
                    update_sync_progress(
                        completed=pushed + failed + skipped,
                        skipped=skipped,
                        failed=failed,
                        current_subject=subj,
                        root=root,
                    )
                    # Update syncs.db periodically (every 10 messages)
                    if syncs_db and run_id and (pushed + failed + skipped) % 10 == 0:
                        syncs_db.update_sync_run(run_id, fetched=pushed, skipped=skipped, failed=failed)

                # Delay between requests (for rate limiting)
                if delay > 0 and not dry_run:
                    time.sleep(delay)

                # Abort after too many consecutive errors
                if consecutive_errors >= max_errors:
                    console.print(f"\n[bold red]Aborting: {consecutive_errors} consecutive errors[/]")
                    aborted = True
                    break

        # Final summary
        echo()
        if dry_run:
            echo(f"Would push: {pushed}")
            if skipped:
                echo(style(f"Would skip: {skipped} (over {max_size}MB)", fg="yellow"))
        else:
            echo(f"Pushed: {pushed}")
            if skipped:
                echo(style(f"Skipped: {skipped} (over {max_size}MB)", fg="yellow"))
            if failed:
                echo(style(f"Failed: {failed}", fg="red"))
                if not verbose and errors:
                    echo("\nErrors:")
                    for msg, error in errors[:5]:
                        subj = (msg.subject or "(no subject)")[:40]
                        echo(f"  {subj}: {error}")

        # Clear push status file (we're done)
        if has_cfg and not dry_run:
            clear_sync_status(root)

        # Complete sync run in syncs.db
        if syncs_db and run_id:
            syncs_db.update_sync_run(run_id, fetched=pushed, skipped=skipped, failed=failed)
            run_status = "aborted" if aborted else ("completed" if failed == 0 else "completed")
            syncs_db.end_sync_run(run_id, run_status)

        # Cleanup
        if syncs_db:
            syncs_db.disconnect()
        if has_cfg and layout and hasattr(layout, 'disconnect'):
            layout.disconnect()
        elif not has_cfg and storage:
            storage.disconnect()

    except Exception as e:
        err(f"Error: {e}")
        sys.exit(1)
    finally:
        if client and client._conn:
            client.disconnect()
