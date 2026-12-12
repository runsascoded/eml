"""Push command for uploading emails to IMAP."""

import atexit
import imaplib
import sqlite3
import sys
import threading
import time
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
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
from ..uids import get_uids_db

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


@dataclass
class Candidate:
    """A local message that may need pushing. `raw` and the headers are read just before it's pushed."""
    message_id: str  # or `<{content hash}@content-hash>`, if it has none
    path: Path
    has_date: bool = True  # whether its `Date` header parses
    flags: set[str] = field(default_factory=set)  # of `PORTABLE_FLAGS`
    source_date: datetime | None = None  # the source server's INTERNALDATE
    raw: bytes | None = None
    date: datetime | None = None
    subject: str = ""


# The flags that mean the same on every server; `\\Recent` and `\\Deleted` don't carry over, nor do servers' own (`$Junk`, …)
PORTABLE_FLAGS = {f.lower(): f for f in ["\\Answered", "\\Draft", "\\Flagged", "\\Seen"]}


# Where the mailbox owner's own writing goes: always pushed as read, whatever the source server says
OWN_FOLDERS = {"[Gmail]/Sent Mail", "[Gmail]/Drafts", "Sent", "Draft", "Drafts"}


def indexed_candidates(root: Path, layout, account: str) -> dict[str, list[Candidate]]:
    """Every message in `index.db`, by folder, with its last known state on the server it was pulled from."""
    with get_uids_db(root) as uids_db:
        state = uids_db.get_source_state(exclude_account=account)
    by_folder = defaultdict(list)
    with closing(sqlite3.connect(root / ".eml" / "index.db")) as conn:
        for path, message_id, content_hash, date in conn.execute("SELECT path, message_id, content_hash, date FROM files ORDER BY path"):
            folder = layout._extract_folder(Path(path))
            states = state.get(content_hash, {})
            flags, internal_date = states.get(folder) or next(iter(states.values()), ([], None))
            by_folder[folder].append(Candidate(
                message_id=message_id or f"<{content_hash}@content-hash>",
                path=root / path,
                has_date=date is not None,
                flags={PORTABLE_FLAGS[f.lower()] for f in flags if f.lower() in PORTABLE_FLAGS},
                source_date=datetime.strptime(internal_date, "%d-%b-%Y %H:%M:%S %z") if internal_date else None,
            ))
    return by_folder


def server_message_ids(client: IMAPClient, dst_type: str) -> set[str]:
    """Message-IDs already on the server: Gmail's All Mail holds every label's; elsewhere, read every folder."""
    folders = ["[Gmail]/All Mail"] if dst_type == "gmail" else [name for flags, _, name, _ in client.list_folders() if "\\Noselect" not in flags]
    ids = set()
    for folder in folders:
        client.select_folder(folder, readonly=True)
        ids |= {m.message_id.strip() for m in client.fetch_overview(client.search("ALL")) if m.message_id}
    return ids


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
@option('-b', '--batch-size', default=50, help="Messages per batch for parallel workers")
@option('-d', '--delay', type=float, default=0, help="Delay between messages (seconds)")
@option('-e', '--max-errors', default=10, help="Abort after N messages in a row fail")
@option('-f', '--folder', help="Push all to single destination folder (disables folder preservation)")
@option('-F', '--source-folder', help="Only push messages from this source folder")
@option('-j', '--jobs', type=int, default=1, help="Parallel connections (default 1)")
@option('-l', '--limit', type=int, help="Max emails to push")
@option('-n', '--dry-run', is_flag=True, help="Show what would be pushed")
@option('-p', '--password', help="IMAP password (overrides account)")
@option('-S', '--max-size', type=int, default=None, help="Skip messages larger than N MB (default: 35 for Gmail, 25 for others)")
@option('-s', '--skip-existing', is_flag=True, help="Skip messages whose Message-ID the server already has, in any folder (e.g. delivered there another way); a message in several local folders goes up once, from the first pushed")
@tag_option
@option('-u', '--user', help="IMAP username (overrides account)")
@option('-v', '--verbose', is_flag=True, help="Show each message")
@option('-x', '--exclude-folder', 'exclude_folders', multiple=True, help="Skip this source folder (repeatable)")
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
    skip_existing: bool,
    tag: str | None,
    user: str | None,
    verbose: bool,
    exclude_folders: tuple[str, ...],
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
      eml push g -x Bulk                  # Push every folder but Bulk
      eml push g -s                       # Skip what the server already has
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

            local = indexed_candidates(root, layout, account) if (root / ".eml" / "index.db").exists() else None

            # Get list of folders to push
            if source_folder:
                folders_to_push = [source_folder]
            elif hasattr(layout, 'folders'):
                folders_to_push = layout.folders()
            else:
                # Fallback: scan all messages to find folders
                folders_to_push = sorted(set(m.folder for m in layout.iter_messages()))

            if local is not None:
                unknown = {*filter(None, [source_folder]), *exclude_folders} - local.keys()
                if unknown:
                    err(f"No local folder {', '.join(sorted(unknown))}. Folders: {', '.join(sorted(local))}")
                    sys.exit(1)
            folders_to_push = [f for f in folders_to_push if f not in exclude_folders]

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

        existing_ids: set[str] = set()
        if skip_existing:
            if dry_run:
                client.connect(dst_user, dst_password)
            echo("Reading Message-IDs already on the server...", nl=False)
            existing_ids = server_message_ids(client, dst_type)
            echo(f" {len(existing_ids):,}")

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

            # Messages that have failed since one last succeeded; at `max_errors`, give up
            consecutive_errors = {"value": 0}
            consecutive_errors_lock = threading.Lock()
            last_error: dict[str, str | None] = {"value": None}
            gave_up = threading.Event()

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
                """Find a local folder's unpushed messages.

                Args:
                    worker_syncs_db: Worker's own SyncsDB connection (thread-safe).
                """
                # Pre-fetch all pushed IDs for this folder (single query)
                pushed_set = worker_syncs_db.get_pushed_ids(account, dst_folder) if worker_syncs_db else set()

                if local is not None:
                    candidates = local[src_folder]
                else:  # no index: parse all files (slow)
                    candidates = [Candidate(m.message_id, m.path) for m in layout.iter_messages(folder=src_folder)]
                return [c for c in candidates if c.message_id not in pushed_set and c.message_id not in existing_ids][:limit]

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
                    msg.date = parsed.date if msg.has_date else msg.source_date or parsed.date
                    msg.subject = parsed.subject
                    msg.message_id = parsed.message_id

                if msg.message_id in existing_ids:  # `--skip-existing`: pushed from another folder earlier in this run
                    if worker_syncs_db and run_id:
                        worker_syncs_db.record_message(run_id, msg_idx, "skipped", error="Already on the server", message_id=msg.message_id)
                    return "skipped", "Already on the server"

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
                    def append():
                        with created_folders_lock:
                            if dst_folder not in created_folders:
                                worker_client.create_folder(dst_folder)
                                created_folders.add(dst_folder)
                        flags = sorted(msg.flags | {"\\Seen"} if dst_folder in OWN_FOLDERS else msg.flags)
                        return worker_client.conn.append(
                            quote_folder(dst_folder),
                            f"({' '.join(flags)})" if flags else None,
                            imaplib.Time2Internaldate(msg.date.timestamp()) if msg.date else None,
                            msg.raw,
                        )

                    try:
                        success = append()
                    except (imaplib.IMAP4.abort, OSError):  # the connection dropped: try this message once more on a new one
                        time.sleep(consecutive_errors["value"])
                        worker_client.reconnect(dst_user, dst_password)
                        success = append()

                    if success[0] == "OK":
                        if skip_existing:
                            existing_ids.add(msg.message_id)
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

                    while not gave_up.is_set():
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
                                with consecutive_errors_lock:
                                    consecutive_errors["value"] = consecutive_errors["value"] + 1 if result_type == "failed" else 0
                                    if consecutive_errors["value"] >= max_errors:
                                        gave_up.set()
                                if gave_up.is_set():
                                    last_error["value"] = error_msg or last_error["value"]
                                    break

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

            aborted = gave_up.is_set()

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
            reason = f"{max_errors} messages in a row failed, the last with: {last_error['value']}" if aborted else None
            syncs_db.end_sync_run(run_id, "aborted" if aborted else "completed", reason)
            if aborted:
                err(f"Aborted: {reason}")

        # Cleanup
        if syncs_db:
            syncs_db.disconnect()
        if has_cfg and layout and hasattr(layout, 'disconnect'):
            layout.disconnect()
        if aborted:
            sys.exit(1)

    except Exception as e:
        err(f"Error: {e}")
        sys.exit(1)
    finally:
        if client and client._conn:
            client.disconnect()
