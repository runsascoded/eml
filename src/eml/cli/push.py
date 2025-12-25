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


def push_folder(
    src_folder: str,
    dst_folder: str,
    layout,
    syncs_db: SyncsDB | None,
    client: IMAPClient | None,
    account: str,
    dst_type: str,
    root,
    has_cfg: bool,
    dry_run: bool,
    limit: int | None,
    allow_missing_dates: bool,
    max_size: int,
    delay: float,
    max_errors: int,
    verbose: bool,
    checkpoint_interval: int,
    console: Console,
    created_folders: set,
    run_id: int | None,
) -> tuple[int, int, int, bool]:
    """Push messages from a single source folder.

    Returns (pushed, skipped, failed, aborted).
    """
    # Display folder mapping
    if src_folder == dst_folder:
        echo(f"Folder: {src_folder}")
    else:
        echo(f"Folder: {src_folder} → {dst_folder}")

    # Get pushed IDs for this destination folder
    pushed_set = syncs_db.get_pushed_ids(account, dst_folder) if syncs_db else set()

    # Count messages in this folder
    folder_count = layout.count(folder=src_folder)
    echo(f"  Messages: {folder_count:,}")

    # Create iterator for unpushed messages in this folder
    def iter_unpushed_folder():
        count = 0
        for msg in layout.iter_messages(folder=src_folder):
            if syncs_db and syncs_db.is_pushed(msg.message_id, account, dst_folder):
                continue
            if limit and count >= limit:
                return
            yield msg
            count += 1

    # Count unpushed
    if dry_run:
        unpushed_list = list(iter_unpushed_folder())
        total = len(unpushed_list)
        unpushed_iter = iter(unpushed_list)
    else:
        # Estimate for progress bar; actual count may differ
        already_pushed = len(pushed_set)
        total = max(0, folder_count - already_pushed)
        if limit:
            total = min(total, limit)
        unpushed_iter = iter_unpushed_folder()

    echo(f"  To push: {total:,}" + (" (estimated)" if not dry_run else ""))

    if total == 0:
        echo(f"  Nothing to push")
        return 0, 0, 0, False

    max_size_bytes = max_size * 1024 * 1024
    pushed = 0
    failed = 0
    skipped = 0
    consecutive_errors = 0
    aborted = False
    errors = []

    def print_result(status: str, subj: str, detail: str | None = None):
        if status == "ok":
            console.print(f"    [green]✓[/] {subj}")
        elif status == "dry":
            console.print(f"    [dim]○ {subj}[/]")
        elif status == "skip":
            msg = f"    [yellow]⊘[/] {subj}"
            if detail:
                msg += f" [dim yellow]({detail})[/]"
            console.print(msg)
        else:
            msg = f"    [red]✗[/] {subj}"
            if verbose and detail:
                msg += f" [dim red]: {detail[:60]}[/]"
            console.print(msg)

    with Progress(
        SpinnerColumn(),
        TextColumn(f"[bold blue]{src_folder}"),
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
                        run_id, pushed + failed + skipped, "skipped",
                        error=f"Size {size_mb:.1f}MB > {max_size}MB",
                        message_id=msg.message_id,
                    )
                if verbose:
                    print_result("skip", subj, f"{size_mb:.1f}MB > {max_size}MB")
                progress.advance(task)
                continue

            # Check for missing date
            if msg.date is None and not allow_missing_dates:
                failed += 1
                consecutive_errors += 1
                path_info = f" ({msg.path})" if hasattr(msg, 'path') and msg.path else ""
                err_msg = f"No parseable date in headers{path_info}"
                errors.append((msg, err_msg))
                if syncs_db and run_id:
                    syncs_db.record_message(
                        run_id, pushed + failed + skipped, "failed",
                        error="No parseable date",
                        message_id=msg.message_id,
                    )
                if verbose:
                    print_result("fail", subj, "no date")
                progress.advance(task)
                continue

            if dry_run:
                if verbose:
                    print_result("dry", subj)
                pushed += 1
            else:
                try:
                    # Create folder if we haven't already
                    if dst_folder not in created_folders and hasattr(client, 'create_folder'):
                        client.create_folder(dst_folder)
                        created_folders.add(dst_folder)

                    # Quote folder name for IMAP
                    quoted_dst = quote_folder(dst_folder)
                    success = client.conn.append(
                        quoted_dst,
                        None,
                        imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                        msg.raw,
                    )
                    if success[0] == "OK":
                        if syncs_db:
                            syncs_db.mark_pushed(msg.message_id, account, dst_folder)
                            log_pushed_message(account, msg.message_id, str(msg.path) if hasattr(msg, 'path') else None, msg.subject, root)
                        pushed += 1
                        consecutive_errors = 0
                        if syncs_db and run_id:
                            rel_path = None
                            if hasattr(msg, 'path') and msg.path:
                                try:
                                    rel_path = str(msg.path.relative_to(root))
                                except ValueError:
                                    rel_path = str(msg.path)
                            syncs_db.record_message(
                                run_id, pushed + failed + skipped, "pushed",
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
                                run_id, pushed + failed + skipped, "failed",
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
                            run_id, pushed + failed + skipped, "failed",
                            error=str(e),
                            message_id=msg.message_id,
                        )
                    if verbose:
                        print_result("fail", subj, str(e))

            progress.advance(task)

            # Update sync status
            if has_cfg and not dry_run:
                update_sync_progress(
                    completed=pushed + failed + skipped,
                    skipped=skipped,
                    failed=failed,
                    current_subject=subj,
                    root=root,
                )

            # Delay between requests
            if delay > 0 and not dry_run:
                time.sleep(delay)

            # Abort after too many consecutive errors
            if consecutive_errors >= max_errors:
                console.print(f"\n[bold red]Aborting: {consecutive_errors} consecutive errors[/]")
                aborted = True
                break

    # Folder summary
    if pushed or failed or skipped:
        parts = []
        if pushed:
            parts.append(f"pushed {pushed:,}")
        if skipped:
            parts.append(f"skipped {skipped:,}")
        if failed:
            parts.append(style(f"failed {failed:,}", fg="red"))
        echo(f"  → {', '.join(parts)}")

    echo()
    return pushed, skipped, failed, aborted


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

            # Get list of folders to push
            if source_folder:
                folders_to_push = [source_folder]
            elif hasattr(layout, 'folders'):
                folders_to_push = layout.folders()
            else:
                # Fallback: scan all messages to find folders
                folders_to_push = sorted(set(m.folder for m in layout.iter_messages()))

            # Fast count of total messages
            with console.status("[bold blue]Counting messages...") as status:
                total_count = layout.count() if hasattr(layout, 'count') else 0

            echo(f"Messages in storage: {total_count:,}")
            echo(f"Folders: {len(folders_to_push)}")
            echo()

        else:
            # Legacy: use SQL storage (doesn't support preserve_folders or per-folder)
            if preserve_folders:
                err("Folder preservation requires tree layout, not SQLite storage.")
                err("Use: eml convert <layout>")
                sys.exit(1)
            folders_to_push = None  # Signal to use legacy mode

        # Check if another push is already running (allow concurrent pull)
        if has_cfg and not dry_run:
            existing = read_sync_status(root)
            if existing and existing.get("operation") == "push":
                pid = existing.get("pid")
                acct_name = existing.get("account", "?")
                fldr = existing.get("folder", "?")
                err(f"Another push is already running: {acct_name}/{fldr} [PID {pid}]")
                err(f"Wait for it to finish or kill it with: kill {pid}")
                sys.exit(1)

        # Create IMAP client
        if has_cfg and isinstance(acct, AccountConfig) and acct.host:
            client = IMAPClient(acct.host, acct.port)
        else:
            client = get_imap_client(dst_type)

        # Track which folders we've created
        created_folders = set()

        if not dry_run:
            client.connect(dst_user, dst_password)

        # Write push status file
        if has_cfg and not dry_run:
            folder_desc = "(all folders)" if preserve_folders else single_folder
            write_sync_status("push", account, folder_desc, total_count, 0, root)
            atexit.register(clear_sync_status, root)

        # Start sync run
        run_id = None
        if has_cfg and not dry_run:
            run_id = syncs_db.start_sync_run("push", account, folder_desc, total_count)

        # Process folders
        total_pushed = 0
        total_skipped = 0
        total_failed = 0
        aborted = False

        if folders_to_push is not None:
            # New per-folder mode
            for src_folder_name in folders_to_push:
                if aborted:
                    break

                # Determine destination folder
                if preserve_folders:
                    dst_folder_name = map_folder(src_folder_name, dst_type)
                else:
                    dst_folder_name = single_folder

                pushed, skipped, failed, folder_aborted = push_folder(
                    src_folder=src_folder_name,
                    dst_folder=dst_folder_name,
                    layout=layout,
                    syncs_db=syncs_db,
                    client=client,
                    account=account,
                    dst_type=dst_type,
                    root=root,
                    has_cfg=has_cfg,
                    dry_run=dry_run,
                    limit=limit,
                    allow_missing_dates=allow_missing_dates,
                    max_size=max_size,
                    delay=delay,
                    max_errors=max_errors,
                    verbose=verbose,
                    checkpoint_interval=checkpoint_interval,
                    console=console,
                    created_folders=created_folders,
                    run_id=run_id,
                )

                total_pushed += pushed
                total_skipped += skipped
                total_failed += failed
                aborted = folder_aborted

                # Update sync run periodically
                if syncs_db and run_id:
                    syncs_db.update_sync_run(run_id, fetched=total_pushed, skipped=total_skipped, failed=total_failed)
        else:
            # Legacy SQL storage mode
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
                storage.disconnect()
                return

            # Legacy single-progress mode (keeping existing behavior)
            max_size_bytes = max_size * 1024 * 1024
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
                task = progress.add_task("push", total=len(unpushed))
                for msg in unpushed:
                    if len(msg.raw) > max_size_bytes:
                        total_skipped += 1
                        progress.advance(task)
                        continue
                    if msg.date is None and not allow_missing_dates:
                        total_failed += 1
                        progress.advance(task)
                        continue
                    if not dry_run:
                        try:
                            quoted_dst = quote_folder(single_folder)
                            success = client.conn.append(
                                quoted_dst,
                                None,
                                imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                                msg.raw,
                            )
                            if success[0] == "OK":
                                storage.mark_pushed(msg.message_id, dst_type, dst_user, single_folder)
                                total_pushed += 1
                            else:
                                total_failed += 1
                        except Exception:
                            total_failed += 1
                    else:
                        total_pushed += 1
                    progress.advance(task)
                    if delay > 0 and not dry_run:
                        time.sleep(delay)

            storage.disconnect()

        # Final summary
        echo("=== Summary ===")
        if dry_run:
            echo(f"Would push: {total_pushed:,}")
            if total_skipped:
                echo(style(f"Would skip: {total_skipped:,} (over {max_size}MB)", fg="yellow"))
        else:
            echo(f"Pushed: {total_pushed:,}")
            if total_skipped:
                echo(style(f"Skipped: {total_skipped:,}", fg="yellow"))
            if total_failed:
                echo(style(f"Failed: {total_failed:,}", fg="red"))

        # Clear push status file
        if has_cfg and not dry_run:
            clear_sync_status(root)

        # Complete sync run
        if syncs_db and run_id:
            syncs_db.update_sync_run(run_id, fetched=total_pushed, skipped=total_skipped, failed=total_failed)
            run_status = "aborted" if aborted else "completed"
            syncs_db.end_sync_run(run_id, run_status)

        # Cleanup
        if syncs_db:
            syncs_db.disconnect()
        if has_cfg and layout and hasattr(layout, 'disconnect'):
            layout.disconnect()

    except Exception as e:
        err(f"Error: {e}")
        sys.exit(1)
    finally:
        if client and client._conn:
            client.disconnect()
