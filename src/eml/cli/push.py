"""Push command for uploading emails to IMAP."""

import atexit
import imaplib
import sys
import threading
import time
from dataclasses import dataclass
from queue import Empty, Queue

import click
from click import argument, echo, option, style
from rich.console import Console, Group
from rich.live import Live
from rich.text import Text
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.table import Table

from ..config import AccountConfig, find_eml_root, load_config
from ..imap import IMAPClient, quote_folder
from ..storage import MessageStorage, get_msgs_db_path
from ..syncs import SyncsDB, get_syncs_db

from .utils import (
    clear_sync_status,
    err,
    get_account_any,
    get_eligible_accounts,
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

# Provider-specific size limits (in MB)
# Gmail: https://support.google.com/mail/answer/6584 - 25MB send limit, but accepts larger via IMAP
# Zoho: 25MB limit
PROVIDER_SIZE_LIMITS = {
    "gmail": 35,  # Gmail accepts up to ~35MB via IMAP append
    "zoho": 25,
}
DEFAULT_SIZE_LIMIT = 25  # Conservative default for unknown providers


# Task types for work-stealing queue
@dataclass
class ScanFolderTask:
    """Scan a local folder for messages to push."""
    src_folder: str
    dst_folder: str
    folder_idx: int


@dataclass
class PushBatchTask:
    """Push a batch of messages to IMAP."""
    src_folder: str
    dst_folder: str
    folder_idx: int
    messages: list  # List of message objects
    batch_idx: int
    total_batches: int


@dataclass
class WorkerState:
    """Mutable state for a worker, displayed in TUI."""
    worker_id: int
    status: str = "starting"  # starting, scanning, pushing, idle, done, failed
    folder: str = ""
    progress: int = 0
    total: int = 0
    pushed: int = 0
    skipped: int = 0


@dataclass
class FolderResult:
    """Result from completing a folder."""
    folder: str
    pushed: int = 0
    skipped: int = 0
    failed: int = 0
    total_candidates: int = 0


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
    acct: AccountConfig,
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
    console: Console,
    created_folders: set,
    run_id: int | None,
    jobs: int = 1,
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
            # Use in-memory set lookup instead of per-message DB query
            if msg.message_id in pushed_set:
                continue
            if limit and count >= limit:
                return
            yield msg
            count += 1

    # Estimate unpushed count (don't enumerate - that reads every file)
    already_pushed = len(pushed_set)
    total = max(0, folder_count - already_pushed)
    if limit:
        total = min(total, limit)

    echo(f"  To push: {total:,} (estimated)")

    if total == 0:
        echo(f"  Nothing to push")
        return 0, 0, 0, False

    # For dry run, just return the estimate - don't iterate through files
    if dry_run:
        echo(f"  → would push {total:,}")
        echo()
        return total, 0, 0, False

    # Collect messages to push (need to iterate once for parallel processing)
    unpushed_msgs = list(iter_unpushed_folder())
    actual_total = len(unpushed_msgs)
    if actual_total != total:
        echo(f"  Actual to push: {actual_total:,}")
        total = actual_total

    if total == 0:
        echo(f"  Nothing to push")
        return 0, 0, 0, False

    max_size_bytes = max_size * 1024 * 1024

    # Thread-safe counters
    lock = threading.Lock()
    counters = {"pushed": 0, "failed": 0, "skipped": 0, "consecutive_errors": 0}
    aborted = threading.Event()
    errors = []

    # Thread-safe folder creation tracking
    created_folders_lock = threading.Lock()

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

    def push_message(msg, worker_client: IMAPClient, progress, task):
        """Push a single message. Called from thread pool."""
        if aborted.is_set():
            return

        subj = (msg.subject or "(no subject)")[:60]
        msg_size = len(msg.raw)

        # Skip oversized messages
        if msg_size > max_size_bytes:
            size_mb = msg_size / 1024 / 1024
            with lock:
                counters["skipped"] += 1
            if syncs_db and run_id:
                syncs_db.record_message(
                    run_id, counters["pushed"] + counters["failed"] + counters["skipped"], "skipped",
                    error=f"Size {size_mb:.1f}MB > {max_size}MB",
                    message_id=msg.message_id,
                )
            if verbose:
                print_result("skip", subj, f"{size_mb:.1f}MB > {max_size}MB")
            progress.advance(task)
            return

        # Check for missing date
        if msg.date is None and not allow_missing_dates:
            with lock:
                counters["failed"] += 1
                counters["consecutive_errors"] += 1
            path_info = f" ({msg.path})" if hasattr(msg, 'path') and msg.path else ""
            err_msg = f"No parseable date in headers{path_info}"
            errors.append((msg, err_msg))
            if syncs_db and run_id:
                syncs_db.record_message(
                    run_id, counters["pushed"] + counters["failed"] + counters["skipped"], "failed",
                    error="No parseable date",
                    message_id=msg.message_id,
                )
            if verbose:
                print_result("fail", subj, "no date")
            progress.advance(task)
            return

        try:
            # Create folder if we haven't already (thread-safe)
            with created_folders_lock:
                if dst_folder not in created_folders and hasattr(worker_client, 'create_folder'):
                    worker_client.create_folder(dst_folder)
                    created_folders.add(dst_folder)

            # Quote folder name for IMAP
            quoted_dst = quote_folder(dst_folder)
            success = worker_client.conn.append(
                quoted_dst,
                None,
                imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                msg.raw,
            )
            if success[0] == "OK":
                if syncs_db:
                    syncs_db.mark_pushed(msg.message_id, account, dst_folder)
                    log_pushed_message(account, msg.message_id, str(msg.path) if hasattr(msg, 'path') else None, msg.subject, root)
                with lock:
                    counters["pushed"] += 1
                    counters["consecutive_errors"] = 0
                if syncs_db and run_id:
                    rel_path = None
                    if hasattr(msg, 'path') and msg.path:
                        try:
                            rel_path = str(msg.path.relative_to(root))
                        except ValueError:
                            rel_path = str(msg.path)
                    syncs_db.record_message(
                        run_id, counters["pushed"] + counters["failed"] + counters["skipped"], "pushed",
                        path=rel_path,
                        message_id=msg.message_id,
                    )
                if verbose:
                    print_result("ok", subj)
            else:
                with lock:
                    counters["failed"] += 1
                    counters["consecutive_errors"] += 1
                err_msg = f"IMAP returned: {success}"
                errors.append((msg, err_msg))
                if syncs_db and run_id:
                    syncs_db.record_message(
                        run_id, counters["pushed"] + counters["failed"] + counters["skipped"], "failed",
                        error=err_msg,
                        message_id=msg.message_id,
                    )
                if verbose:
                    print_result("fail", subj, err_msg)
        except Exception as e:
            with lock:
                counters["failed"] += 1
                counters["consecutive_errors"] += 1
            errors.append((msg, str(e)))
            if syncs_db and run_id:
                syncs_db.record_message(
                    run_id, counters["pushed"] + counters["failed"] + counters["skipped"], "failed",
                    error=str(e),
                    message_id=msg.message_id,
                )
            if verbose:
                print_result("fail", subj, str(e))

        progress.advance(task)

        # Update sync status
        if has_cfg:
            update_sync_progress(
                completed=counters["pushed"] + counters["failed"] + counters["skipped"],
                skipped=counters["skipped"],
                failed=counters["failed"],
                current_subject=subj,
                root=root,
            )

        # Delay between requests (per-worker)
        if delay > 0:
            time.sleep(delay)

        # Check for abort condition
        with lock:
            if counters["consecutive_errors"] >= max_errors:
                console.print(f"\n[bold red]Aborting: {counters['consecutive_errors']} consecutive errors[/]")
                aborted.set()

    # Show parallel indicator
    if jobs > 1:
        echo(f"  Workers: {jobs}")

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

        if jobs == 1:
            # Single-threaded: use the existing connection
            for msg in unpushed_msgs:
                if aborted.is_set():
                    break
                push_message(msg, client, progress, task)
        else:
            # Multi-threaded: use work queues per worker
            # Each worker has its own connection and processes from its own queue
            dst_user = acct.user
            dst_password = acct.password

            # Distribute messages across worker queues (round-robin)
            work_queues: list[Queue] = [Queue() for _ in range(jobs)]
            for i, msg in enumerate(unpushed_msgs):
                work_queues[i % jobs].put(msg)

            def worker_thread(worker_id: int, queue: Queue):
                """Worker thread: create connection, process queue."""
                # Create connection for this worker
                if worker_id == 0:
                    worker_client = client  # Reuse main client
                else:
                    if has_cfg and acct.host:
                        worker_client = IMAPClient(acct.host, acct.port)
                    else:
                        worker_client = get_imap_client(dst_type)
                    worker_client.connect(dst_user, dst_password)

                try:
                    while not queue.empty() and not aborted.is_set():
                        msg = queue.get_nowait()
                        push_message(msg, worker_client, progress, task)
                except Exception:
                    pass  # Queue empty
                finally:
                    # Disconnect (except main client)
                    if worker_id > 0 and worker_client and worker_client._conn:
                        try:
                            worker_client.disconnect()
                        except Exception:
                            pass

            # Start worker threads
            threads = []
            for i in range(jobs):
                t = threading.Thread(target=worker_thread, args=(i, work_queues[i]))
                t.start()
                threads.append(t)

            # Wait for all workers
            for t in threads:
                t.join()

    # Folder summary
    pushed = counters["pushed"]
    skipped = counters["skipped"]
    failed = counters["failed"]
    was_aborted = aborted.is_set()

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
    return pushed, skipped, failed, was_aborted


@click.command(no_args_is_help=True)
@require_init
@option('-A', '--allow-missing-dates', is_flag=True, help="Allow pushing emails without parseable dates (uses current time)")
@option('-b', '--batch-size', default=50, help="Messages per batch for parallel workers")
@option('-d', '--delay', type=float, default=0, help="Delay between messages (seconds)")
@option('-e', '--max-errors', default=10, help="Abort after N consecutive errors")
@option('-f', '--folder', help="Push all to single destination folder (disables folder preservation)")
@option('-F', '--source-folder', help="Only push messages from this source folder")
@option('-j', '--jobs', type=int, default=1, help="Parallel connections (default 1)")
@option('-l', '--limit', type=int, help="Max emails to push")
@option('-n', '--dry-run', is_flag=True, help="Show what would be pushed")
@option('-p', '--password', help="IMAP password (overrides account)")
@option('-S', '--max-size', type=int, default=None, help="Skip messages larger than N MB (default: 35 for Gmail, 25 for others)")
@tag_option
@option('-u', '--user', help="IMAP username (overrides account)")
@option('-v', '--verbose', is_flag=True, help="Show each message")
@argument('account', required=False)
def push(
    allow_missing_dates: bool,
    batch_size: int,
    delay: float,
    max_errors: int,
    folder: str | None,
    source_folder: str | None,
    jobs: int,
    limit: int | None,
    dry_run: bool,
    password: str | None,
    max_size: int | None,
    tag: str | None,
    user: str | None,
    verbose: bool,
    account: str | None,
):
    """Push emails from local storage to IMAP destination.

    By default, preserves source folder structure (Inbox→INBOX, Sent→[Gmail]/Sent Mail).
    Use -f to push all messages to a single destination folder.

    If ACCOUNT is omitted and exactly one push-eligible account exists, it will be used.

    \b
    Examples:
      eml push                            # Auto-select if one push-eligible account
      eml push g                          # Push preserving folders
      eml push g -f INBOX                 # Push all to single folder
      eml push g -F Sent                  # Push only Sent folder (→ [Gmail]/Sent Mail)
      eml ps zoho -n                      # Dry run
      eml push zoho -l 10 -v              # Push 10, verbose
    """
    # Auto-select account if not provided
    if not account:
        eligible = get_eligible_accounts("push")
        if len(eligible) == 0:
            err("No push-eligible accounts configured.")
            err("  eml account add g/user gmail user@example.com")
            sys.exit(1)
        elif len(eligible) == 1:
            account = eligible[0][0]
            echo(f"Using account: {account}")
        else:
            err("Multiple push-eligible accounts found. Specify one:")
            for name, acct in eligible:
                mode_info = f" [{acct.mode}]" if acct.mode != "both" else ""
                err(f"  {name}{mode_info}")
            sys.exit(1)

    # Look up account
    acct = get_account_any(account)
    if not acct:
        err(f"Account '{account}' not found.")
        err("  eml account add g/user gmail user@example.com")
        sys.exit(1)

    # Check account mode restriction
    if hasattr(acct, 'mode') and acct.mode == "pull":
        err(f"Account '{account}' is configured as pull-only.")
        err("Use a different account, or update with: eml account add --push-only ...")
        sys.exit(1)

    dst_type = acct.type
    dst_user = user or acct.user
    dst_password = password or acct.password
    single_folder = folder  # If set, push all to this folder (disables preservation)
    preserve_folders = single_folder is None

    # Compute effective max_size based on provider
    if max_size is None:
        max_size = PROVIDER_SIZE_LIMITS.get(dst_type, DEFAULT_SIZE_LIMIT)
    echo(f"Max message size: {max_size}MB ({dst_type})")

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
    if jobs > 1:
        echo(f"Parallel: {jobs} connections")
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
            # Use check_same_thread=False for parallel jobs
            syncs_db = SyncsDB(root / ".eml")
            syncs_db.connect(check_same_thread=(jobs == 1))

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
            echo("Connecting to IMAP server...", nl=False)
            client.connect(dst_user, dst_password)
            echo(" done")

        # Write push status file
        if has_cfg and not dry_run:
            folder_desc = "*" if preserve_folders else single_folder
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
            if False:  # Always use parallel path for consistent TUI
                # Sequential folder processing - use existing push_folder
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
                        acct=acct,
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
                        console=console,
                        created_folders=created_folders,
                        run_id=run_id,
                        jobs=1,
                    )

                    total_pushed += pushed
                    total_skipped += skipped
                    total_failed += failed
                    aborted = folder_aborted

                    # Update sync run periodically
                    if syncs_db and run_id:
                        syncs_db.update_sync_run(run_id, fetched=total_pushed, skipped=total_skipped, failed=total_failed)

            else:
                # Parallel processing with work-stealing queue (ScanFolderTask/PushBatchTask)
                # Always use this path for consistent TUI (even for jobs=1)
                num_workers = max(1, min(jobs, len(folders_to_push)))

                # Work queue: ScanFolderTask or PushBatchTask
                work_queue: Queue[ScanFolderTask | PushBatchTask] = Queue()

                # Initially populate with scan tasks
                for i, src_folder_name in enumerate(folders_to_push):
                    if preserve_folders:
                        dst_folder_name = map_folder(src_folder_name, dst_type)
                    else:
                        dst_folder_name = single_folder
                    work_queue.put(ScanFolderTask(
                        src_folder=src_folder_name,
                        dst_folder=dst_folder_name,
                        folder_idx=i,
                    ))

                # Shared state for TUI
                worker_states: list[WorkerState] = [WorkerState(worker_id=i) for i in range(num_workers)]
                completed_folders: list[FolderResult] = []
                state_lock = threading.Lock()

                # Track folder batch completion
                # Each folder tracks: total_batches, completed, pushed, skipped, failed, total_msgs, ever_active
                folder_progress: dict[str, dict] = {}
                folder_progress_lock = threading.Lock()

                # Track active scans to prevent premature worker exit
                active_scans = threading.Semaphore(len(folders_to_push))
                scans_remaining = len(folders_to_push)
                scans_lock = threading.Lock()

                # Shared locks
                created_folders_lock = threading.Lock()
                totals_lock = threading.Lock()
                totals = {"pushed": 0, "skipped": 0, "failed": 0}

                # Global message counter for record_message uid parameter
                msg_counter = {"value": 0}
                msg_counter_lock = threading.Lock()

                max_size_bytes = max_size * 1024 * 1024

                # Track timing for ETA
                start_time = time.time()
                total_to_process = 0  # Will be set after all scans complete

                def make_display():
                    """Generate Rich display for TUI."""
                    # Calculate timing stats
                    elapsed = time.time() - start_time
                    if elapsed >= 3600:
                        elapsed_str = f"{int(elapsed // 3600)}:{int((elapsed % 3600) // 60):02d}:{int(elapsed % 60):02d}"
                    else:
                        elapsed_str = f"{int(elapsed // 60)}:{int(elapsed % 60):02d}"

                    # Calculate total and done from folder_progress
                    total = 0
                    done = 0
                    with folder_progress_lock:
                        for fp in folder_progress.values():
                            total += fp["total_msgs"]
                            # Completed batches in this folder
                            done += fp["pushed"] + fp["skipped"] + fp["failed"]
                    # Add in-flight progress from active workers
                    with state_lock:
                        for ws in worker_states:
                            if ws.status == "pushing":
                                done += ws.progress

                    # Rate and ETA
                    rate = done / elapsed if elapsed > 0 else 0
                    remaining = total - done if total > done else 0
                    eta_secs = remaining / rate if rate > 0 else 0
                    if rate <= 0:
                        eta_str = "—"
                    elif eta_secs >= 3600:
                        eta_str = f"{int(eta_secs // 3600)}:{int((eta_secs % 3600) // 60):02d}:{int(eta_secs % 60):02d}"
                    else:
                        eta_str = f"{int(eta_secs // 60)}:{int(eta_secs % 60):02d}"

                    # Progress summary line - show 1 decimal for large totals
                    pct = done * 100 / total if total > 0 else 0
                    pct_str = f"{pct:.1f}" if total >= 1000 else f"{int(pct)}"
                    summary = f"[bold]Progress:[/] {done:,}/{total:,} ({pct_str}%) | [dim]Elapsed:[/] {elapsed_str} | [dim]Rate:[/] {rate:.1f}/s | [dim]ETA:[/] {eta_str}"
                    summary_text = Text.from_markup(summary)

                    # Completed folders (last N)
                    completed_table = Table.grid(padding=(0, 2))
                    completed_table.add_column("Status", width=3)
                    completed_table.add_column("Folder", width=30)
                    completed_table.add_column("Stats", width=40)

                    with state_lock:
                        for result in completed_folders[-10:]:
                            stats_parts = []
                            if result.pushed:
                                stats_parts.append(f"[green]{result.pushed} pushed[/]")
                            if result.skipped:
                                stats_parts.append(f"[yellow]{result.skipped} skipped[/]")
                            if result.failed:
                                stats_parts.append(f"[red]{result.failed} failed[/]")
                            if not stats_parts:
                                stats_parts.append("[dim]0 to push[/]")
                            completed_table.add_row(
                                "[green]✓[/]",
                                result.folder[:30],
                                " ".join(stats_parts)
                            )

                    # In-progress folders (aggregated across workers)
                    in_progress_table = Table.grid(padding=(0, 2))
                    in_progress_table.add_column("Status", width=3)
                    in_progress_table.add_column("Folder", width=30)
                    in_progress_table.add_column("Progress", width=40)

                    with folder_progress_lock:
                        for folder_name, fp in folder_progress.items():
                            if fp["completed"] >= fp["total_batches"]:
                                continue  # Already in completed_folders
                            total_msgs = fp["total_msgs"]
                            # Include completed batch progress
                            done_msgs = fp["pushed"] + fp["skipped"] + fp["failed"]
                            # Check if any workers are on this folder + add in-flight progress
                            has_active_workers = False
                            with state_lock:
                                for ws in worker_states:
                                    if ws.folder == folder_name and ws.status == "pushing":
                                        has_active_workers = True
                                        done_msgs += ws.progress
                            pct = done_msgs * 100 / total_msgs if total_msgs else 0
                            pct_str = f"{pct:.1f}" if total_msgs >= 1000 else f"{int(pct)}"
                            ever_active = fp.get("ever_active", False)

                            # Three states: active (has workers), paused (had workers, none now), queued (never had workers)
                            if has_active_workers:
                                # Active: bright cyan with animated indicator
                                bar_len = 20
                                filled = int(pct * bar_len // 100)
                                bar = "━" * filled + "╸" + "─" * (bar_len - filled - 1)
                                in_progress_table.add_row(
                                    "[cyan]⋯[/]",
                                    folder_name[:30],
                                    f"[cyan]{bar}[/] {done_msgs:,}/{total_msgs:,} ({pct_str}%)"
                                )
                            elif ever_active and done_msgs > 0:
                                # Paused: has progress but no current workers - show dimmed bar
                                bar_len = 20
                                filled = int(pct * bar_len // 100)
                                bar = "━" * filled + "╸" + "─" * (bar_len - filled - 1)
                                in_progress_table.add_row(
                                    "[yellow]◦[/]",
                                    f"[yellow]{folder_name[:30]}[/]",
                                    f"[dim yellow]{bar}[/] [yellow]{done_msgs:,}/{total_msgs:,} ({pct_str}%)[/]"
                                )
                            else:
                                # Queued: never started - most dim, no progress bar
                                in_progress_table.add_row(
                                    "[dim]○[/]",
                                    f"[dim]{folder_name[:30]}[/]",
                                    f"[dim]... queued ({total_msgs:,} msgs)[/]"
                                )

                    # Active workers
                    active_table = Table(show_header=True, show_edge=False, box=None)
                    active_table.add_column("#", width=2, style="dim")
                    active_table.add_column("Status", width=10)
                    active_table.add_column("Folder", width=28)
                    active_table.add_column("Progress", width=25)

                    with state_lock:
                        for ws in worker_states:
                            if ws.status == "done":
                                continue
                            progress_str = ""
                            if ws.status == "pushing" and ws.total > 0:
                                pct = ws.progress * 100 // ws.total if ws.total else 0
                                bar_len = 15
                                filled = pct * bar_len // 100
                                bar = "━" * filled + "╸" + "─" * (bar_len - filled - 1)
                                progress_str = f"[cyan]{bar}[/] {ws.progress}/{ws.total}"
                            elif ws.status == "scanning":
                                progress_str = "[dim]finding messages...[/]"

                            status_color = {
                                "starting": "yellow",
                                "scanning": "blue",
                                "pushing": "cyan",
                                "idle": "dim",
                                "done": "green",
                                "failed": "red",
                            }.get(ws.status, "white")

                            active_table.add_row(
                                str(ws.worker_id),
                                f"[{status_color}]{ws.status}[/]",
                                (ws.folder[:28] if ws.folder else ""),
                                progress_str
                            )

                    return Group(summary_text, "", completed_table, in_progress_table, "", active_table)

                def scan_folder_for_messages(src_folder: str, dst_folder: str, worker_syncs_db: SyncsDB | None):
                    """Scan local folder for unpushed messages. Returns list of (path, message_id) or StoredMessage.

                    Args:
                        worker_syncs_db: Worker's own SyncsDB connection (thread-safe).
                    """
                    # Pre-fetch all pushed IDs for this folder (single query)
                    pushed_set = worker_syncs_db.get_pushed_ids(account, dst_folder) if worker_syncs_db else set()

                    # Fast path: use index.db if available (avoids parsing .eml files)
                    index_path = root / ".eml" / "index.db"
                    if index_path.exists():
                        import sqlite3 as idx_sqlite
                        idx_conn = idx_sqlite.connect(index_path, check_same_thread=False)
                        idx_conn.row_factory = idx_sqlite.Row
                        cur = idx_conn.execute(
                            "SELECT message_id, path FROM files WHERE message_id IS NOT NULL AND path LIKE ?",
                            (f"{src_folder}/%",)
                        )
                        # Get unpushed (message_id, path) pairs
                        unpushed = [(row["message_id"], row["path"]) for row in cur
                                    if row["message_id"] not in pushed_set]
                        idx_conn.close()

                        if limit:
                            unpushed = unpushed[:limit]

                        # Return lightweight objects - defer file parsing to batch workers
                        # This makes scanning O(1) instead of O(n) file reads
                        from types import SimpleNamespace
                        return [SimpleNamespace(message_id=mid, path=root / p, raw=None, date=None, subject="")
                                for mid, p in unpushed]

                    # Fallback: parse all files (slow)
                    messages = []
                    count = 0
                    for msg in layout.iter_messages(folder=src_folder):
                        if msg.message_id in pushed_set:
                            continue
                        if limit and count >= limit:
                            break
                        messages.append(msg)
                        count += 1

                    return messages

                def push_single_message(msg, worker_client: IMAPClient, dst_folder: str, msg_idx: int, worker_syncs_db: SyncsDB | None):
                    """Push a single message. Returns (result_type, error_msg).

                    Args:
                        worker_syncs_db: Worker's own SyncsDB connection (thread-safe).
                    """
                    if dry_run:
                        return "pushed", None

                    # Lazy load: parse file if not already parsed
                    if msg.raw is None:
                        parsed = layout._parse_eml(msg.path)
                        if not parsed:
                            if worker_syncs_db and run_id:
                                worker_syncs_db.record_message(run_id, msg_idx, "failed",
                                    error=f"Could not parse {msg.path}", message_id=msg.message_id)
                            return "failed", f"Could not parse {msg.path}"
                        msg.raw = parsed.raw
                        msg.date = parsed.date
                        msg.subject = parsed.subject
                        msg.message_id = parsed.message_id

                    msg_size = len(msg.raw)

                    # Skip oversized messages
                    if msg_size > max_size_bytes:
                        size_mb = msg_size / 1024 / 1024
                        if worker_syncs_db and run_id:
                            worker_syncs_db.record_message(run_id, msg_idx, "skipped",
                                error=f"Size {size_mb:.1f}MB > {max_size}MB", message_id=msg.message_id)
                        return "skipped", f"Size {size_mb:.1f}MB > {max_size}MB"

                    # Check for missing date
                    if msg.date is None and not allow_missing_dates:
                        if worker_syncs_db and run_id:
                            worker_syncs_db.record_message(run_id, msg_idx, "failed",
                                error="No parseable date", message_id=msg.message_id)
                        return "failed", "No parseable date"

                    try:
                        # Create folder if needed
                        with created_folders_lock:
                            if dst_folder not in created_folders and hasattr(worker_client, 'create_folder'):
                                try:
                                    worker_client.create_folder(dst_folder)
                                except Exception:
                                    pass  # Folder may already exist
                                created_folders.add(dst_folder)

                        # Push to IMAP
                        quoted_dst = quote_folder(dst_folder)
                        success = worker_client.conn.append(
                            quoted_dst,
                            None,
                            imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                            msg.raw,
                        )

                        if success[0] == "OK":
                            if worker_syncs_db:
                                worker_syncs_db.mark_pushed(msg.message_id, account, dst_folder)
                                log_pushed_message(account, msg.message_id, str(msg.path) if hasattr(msg, 'path') else None, msg.subject, root)
                            if worker_syncs_db and run_id:
                                rel_path = str(msg.path.relative_to(root)) if hasattr(msg, 'path') and msg.path else None
                                worker_syncs_db.record_message(run_id, msg_idx, "pushed",
                                    path=rel_path, message_id=msg.message_id)
                            return "pushed", None
                        else:
                            if worker_syncs_db and run_id:
                                worker_syncs_db.record_message(run_id, msg_idx, "failed",
                                    error=f"IMAP returned: {success}", message_id=msg.message_id)
                            return "failed", f"IMAP returned: {success}"

                    except Exception as e:
                        try:
                            if worker_syncs_db and run_id:
                                worker_syncs_db.record_message(run_id, msg_idx, "failed",
                                    error=str(e), message_id=msg.message_id)
                        except Exception:
                            pass  # Don't let recording failure kill the worker
                        return "failed", str(e)

                def worker_thread(worker_id: int):
                    """Worker: process ScanFolderTask and PushBatchTask from queue."""
                    nonlocal scans_remaining
                    ws = worker_states[worker_id]
                    worker_client = None
                    worker_syncs_db = None

                    try:
                        # Create IMAP connection
                        ws.status = "starting"
                        if not dry_run:
                            if worker_id == 0:
                                worker_client = client
                            else:
                                if has_cfg and acct.host:
                                    worker_client = IMAPClient(acct.host, acct.port)
                                else:
                                    worker_client = get_imap_client(dst_type)
                                worker_client.connect(dst_user, dst_password)

                        # Create worker's own SyncsDB connection (thread-safe)
                        # Need this even in dry_run to check pushed_ids for accurate counts
                        if has_cfg:
                            worker_syncs_db = get_syncs_db(root)
                            worker_syncs_db.connect()

                        ws.status = "idle"

                        while True:
                            try:
                                task = work_queue.get(timeout=0.5)
                            except Empty:
                                # Only exit when queue is empty AND all scans are done
                                with scans_lock:
                                    all_scans_done = scans_remaining == 0
                                    remaining = scans_remaining
                                qsize = work_queue.qsize()
                                if qsize == 0 and all_scans_done:
                                    # Log worker exit for debugging
                                    console.log(f"[dim]Worker {worker_id} exiting: qsize=0, scans_remaining=0[/]")
                                    break
                                # Debug: log when we're waiting but not exiting
                                # console.log(f"[dim]W{worker_id}: qsize={qsize}, scans={remaining}[/]")
                                continue

                            if isinstance(task, ScanFolderTask):
                                # SCAN: find messages to push in this folder
                                ws.status = "scanning"
                                ws.folder = task.src_folder
                                ws.progress = 0
                                ws.total = 0

                                try:
                                    messages = scan_folder_for_messages(task.src_folder, task.dst_folder, worker_syncs_db)

                                    if not messages:
                                        # No messages to push - folder done
                                        with state_lock:
                                            completed_folders.append(FolderResult(
                                                folder=task.src_folder,
                                                pushed=0,
                                                skipped=0,
                                                failed=0,
                                                total_candidates=0,
                                            ))
                                    else:
                                        # Split into batches and enqueue PushBatchTasks
                                        batches = [messages[i:i + batch_size] for i in range(0, len(messages), batch_size)]
                                        total_batches = len(batches)

                                        with folder_progress_lock:
                                            folder_progress[task.src_folder] = {
                                                "total_batches": total_batches,
                                                "completed": 0,
                                                "pushed": 0,
                                                "skipped": 0,
                                                "failed": 0,
                                                "total_msgs": len(messages),
                                                "ever_active": False,  # Will be set True when a worker starts on it
                                            }

                                        for batch_idx, batch in enumerate(batches):
                                            work_queue.put(PushBatchTask(
                                                src_folder=task.src_folder,
                                                dst_folder=task.dst_folder,
                                                folder_idx=task.folder_idx,
                                                messages=batch,
                                                batch_idx=batch_idx,
                                                total_batches=total_batches,
                                            ))

                                except Exception as e:
                                    # Scan failed - capture error for debugging
                                    err_msg = f"{type(e).__name__}: {e}"
                                    with state_lock:
                                        completed_folders.append(FolderResult(
                                            folder=f"{task.src_folder} ({err_msg[:40]})",
                                            pushed=0,
                                            skipped=0,
                                            failed=1,
                                            total_candidates=0,
                                        ))
                                finally:
                                    # Mark scan as done so workers know when all scans complete
                                    with scans_lock:
                                        scans_remaining -= 1

                            elif isinstance(task, PushBatchTask):
                                # PUSH: push batch of messages
                                ws.status = "pushing"
                                ws.folder = task.src_folder
                                ws.progress = 0
                                ws.total = len(task.messages)
                                ws.pushed = 0
                                ws.skipped = 0

                                # Mark folder as ever having had a worker
                                with folder_progress_lock:
                                    if task.src_folder in folder_progress:
                                        folder_progress[task.src_folder]["ever_active"] = True

                                batch_pushed = 0
                                batch_skipped = 0
                                batch_failed = 0

                                for msg in task.messages:
                                    # Get unique message index for record_message
                                    with msg_counter_lock:
                                        msg_idx = msg_counter["value"]
                                        msg_counter["value"] += 1

                                    result_type, error_msg = push_single_message(msg, worker_client, task.dst_folder, msg_idx, worker_syncs_db)
                                    if result_type == "pushed":
                                        batch_pushed += 1
                                        ws.pushed += 1
                                    elif result_type == "skipped":
                                        batch_skipped += 1
                                        ws.skipped += 1
                                    else:
                                        batch_failed += 1
                                    ws.progress += 1

                                    # Delay between requests
                                    if delay > 0 and not dry_run:
                                        time.sleep(delay)

                                # Update folder progress
                                folder_done = False
                                with folder_progress_lock:
                                    if task.src_folder in folder_progress:
                                        fp = folder_progress[task.src_folder]
                                        fp["completed"] += 1
                                        fp["pushed"] += batch_pushed
                                        fp["skipped"] += batch_skipped
                                        fp["failed"] += batch_failed

                                        if fp["completed"] >= fp["total_batches"]:
                                            folder_done = True
                                            folder_result = FolderResult(
                                                folder=task.src_folder,
                                                pushed=fp["pushed"],
                                                skipped=fp["skipped"],
                                                failed=fp["failed"],
                                                total_candidates=fp["total_msgs"],
                                            )

                                if folder_done:
                                    with state_lock:
                                        completed_folders.append(folder_result)
                                    with totals_lock:
                                        totals["pushed"] += folder_result.pushed
                                        totals["skipped"] += folder_result.skipped
                                        totals["failed"] += folder_result.failed

                            ws.status = "idle"
                            ws.folder = ""

                    except Exception as e:
                        ws.status = "failed"
                        console.log(f"[red]Worker {worker_id} failed: {type(e).__name__}: {e}[/]")
                    finally:
                        ws.status = "done"
                        # Cleanup
                        if worker_syncs_db:
                            try:
                                worker_syncs_db.disconnect()
                            except Exception:
                                pass
                        if worker_id > 0 and worker_client and worker_client._conn:
                            try:
                                worker_client.disconnect()
                            except Exception:
                                pass

                # Run with Live TUI
                echo(f"Parallel push: {len(folders_to_push)} folders, {num_workers} workers")
                echo()

                with Live(make_display(), refresh_per_second=4, console=console) as live:
                    threads = []
                    for i in range(num_workers):
                        t = threading.Thread(target=worker_thread, args=(i,), daemon=True)
                        t.start()
                        threads.append(t)

                    # Update display while workers run
                    last_progress_update = 0
                    while any(t.is_alive() for t in threads):
                        live.update(make_display())

                        # Update live progress for web UI every second
                        now = time.time()
                        if syncs_db and run_id and now - last_progress_update >= 1.0:
                            last_progress_update = now
                            elapsed = now - start_time

                            # Gather stats - must get worker state first to calculate in-flight per folder
                            total = 0
                            done = 0

                            # First, get worker state to know in-flight progress per folder
                            with state_lock:
                                workers_data = []
                                in_flight_per_folder: dict[str, int] = {}
                                in_flight_pushed = 0
                                in_flight_skipped = 0
                                for ws in worker_states:
                                    workers_data.append({
                                        "id": ws.worker_id,
                                        "status": ws.status,
                                        "folder": ws.folder,
                                        "progress": ws.progress,
                                        "total": ws.total,
                                    })
                                    if ws.status == "pushing" and ws.folder:
                                        in_flight_per_folder[ws.folder] = in_flight_per_folder.get(ws.folder, 0) + ws.progress
                                        in_flight_pushed += ws.pushed
                                        in_flight_skipped += ws.skipped

                            # Now gather folder data including in-flight progress
                            with folder_progress_lock:
                                folders_data = []
                                for folder_name, fp in folder_progress.items():
                                    total += fp["total_msgs"]
                                    # Completed batch progress
                                    folder_done = fp["pushed"] + fp["skipped"] + fp["failed"]
                                    # Add in-flight worker progress for this folder
                                    folder_done += in_flight_per_folder.get(folder_name, 0)
                                    done += folder_done

                                    # Determine status: completed, active, paused, queued
                                    if fp["completed"] >= fp["total_batches"]:
                                        status = "completed"
                                        active_workers = 0
                                    else:
                                        active_workers = sum(1 for ws in workers_data
                                                            if ws["folder"] == folder_name and ws["status"] == "pushing")
                                        if active_workers > 0:
                                            status = "active"
                                        elif fp.get("ever_active", False):
                                            status = "paused"
                                        else:
                                            status = "queued"

                                    folders_data.append({
                                        "folder": folder_name,
                                        "total": fp["total_msgs"],
                                        "done": folder_done,
                                        "pushed": fp["pushed"],
                                        "skipped": fp["skipped"],
                                        "failed": fp["failed"],
                                        "status": status,
                                        "active_workers": active_workers,
                                    })

                            rate = done / elapsed if elapsed > 0 else 0
                            remaining = total - done if total > done else 0
                            eta_secs = int(remaining / rate) if rate > 0 else 0

                            # Sum pushed/skipped/failed from folder_progress + in-flight workers
                            total_pushed = sum(fp["pushed"] for fp in folder_progress.values()) + in_flight_pushed
                            total_skipped = sum(fp["skipped"] for fp in folder_progress.values()) + in_flight_skipped
                            total_failed = sum(fp["failed"] for fp in folder_progress.values())

                            syncs_db.update_live_progress(
                                run_id=run_id,
                                total_msgs=total,
                                done_msgs=done,
                                pushed=total_pushed,
                                skipped=total_skipped,
                                failed=total_failed,
                                rate=rate,
                                eta_seconds=eta_secs,
                                folders=folders_data,
                                workers=workers_data,
                            )

                        time.sleep(0.25)

                    for t in threads:
                        t.join()

                # Clear live progress now that sync is done
                if syncs_db and run_id:
                    syncs_db.clear_live_progress(run_id)

                # Update totals from folder_progress (includes partial folders if killed)
                with folder_progress_lock:
                    total_pushed = sum(fp["pushed"] for fp in folder_progress.values())
                    total_skipped = sum(fp["skipped"] for fp in folder_progress.values())
                    total_failed = sum(fp["failed"] for fp in folder_progress.values())

                # Update sync run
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
