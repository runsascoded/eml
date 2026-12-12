"""Pull command for fetching emails from IMAP."""

import atexit
import re
import sys
import threading
from dataclasses import dataclass, field
from datetime import datetime
from queue import Empty, Queue

import click
from click import argument, echo, option, style
from rich.console import Console, Group
from rich.live import Live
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
from ..imap import IMAPClient
from ..index import FileIndex
from ..layouts.path_template import content_hash
from ..storage import MessageStorage, get_msgs_db_path
from ..syncs import SyncsDB, get_syncs_db
from ..uids import UidsDB, get_uids_db

from .utils import (
    clear_sync_status,
    err,
    get_account_any,
    get_eligible_accounts,
    get_imap_client,
    get_storage_layout,
    has_config,
    read_sync_status,
    require_init,
    tag_option,
    update_sync_progress,
    write_sync_status,
)


# Task types for work-stealing queue
@dataclass
class ScanTask:
    """Scan a folder for UIDs to fetch."""
    folder: str
    folder_idx: int


@dataclass
class FetchTask:
    """Fetch a batch of messages from a folder."""
    folder: str
    folder_idx: int
    uids: list[bytes]
    uidvalidity: int
    batch_idx: int
    total_batches: int


@dataclass
class WorkerState:
    """Mutable state for a worker, displayed in TUI."""
    worker_id: int
    status: str = "starting"  # starting, scanning, fetching, idle, done, failed
    folder: str = ""
    progress: int = 0
    total: int = 0
    fetched: int = 0
    skipped: int = 0


@dataclass
class FolderResult:
    """Result from completing a folder."""
    folder: str
    fetched: int = 0
    skipped: int = 0
    failed: int = 0
    total_candidates: int = 0


def search_server_uids(
    client: IMAPClient,
    uids_db: UidsDB | None,
    account: str,
    folder: str,
    uidvalidity: int | None,
    search: str,
) -> list[bytes]:
    """UIDs matching an IMAP SEARCH in the selected folder.

    Their read state is recorded, as for any pulled message, but the folder's cache isn't refreshed
    (no `record_server_folder`), so a later pull without `--search` doesn't take the matches for the whole folder.
    """
    matches = client.search(search)
    if uids_db and uidvalidity:
        uids_db.record_server_uids(account, folder, uidvalidity, [(int(u), None) for u in matches])
        uids_db.record_server_state(account, folder, uidvalidity, client.fetch_state(matches))
    return matches


ADDRESS_FIELDS = ["FROM", "TO", "CC", "BCC", "DELIVERED-TO", "X-APPARENTLY-TO", "X-ORIGINAL-TO", "ENVELOPE-TO", "RESENT-TO", "RESENT-CC"]
ADDRESS = re.compile(rb"[\w.+'=-]+@[\w-]+(?:\.[\w-]+)+")


def addressed_uids(client, uids: list[bytes], addresses: tuple[str, ...]) -> list[bytes]:
    """The UIDs of messages from, to, cc'ing or bcc'ing one of `addresses`, or delivered to it (by Bcc or a list).

    Matched here, on the fetched headers, rather than by the server's SEARCH: servers match differently,
    and some (Yahoo) stop at 1,000 results without saying so. Delivery headers count where the server serves them
    (Yahoo leaves its `X-Apparently-To` out of header fetches). An address starting with `@` matches its whole domain.
    """
    exact = {a.lower() for a in addresses if not a.startswith("@")}
    domains = tuple(a.lower() for a in addresses if a.startswith("@"))
    headers = client.fetch_header_fields(uids, ADDRESS_FIELDS) if uids else {}

    def wanted(raw: bytes) -> bool:
        found = {m.decode("latin-1").lower() for m in ADDRESS.findall(raw)}
        return bool(found & exact) or any(a.endswith(domains) for a in found)

    return [u for u in uids if wanted(headers.get(int(u), b""))]


def pull_folder(
    client: IMAPClient,
    src_folder: str,
    account: str,
    src_user: str,
    src_password: str,
    root,
    has_cfg: bool,
    layout,
    storage,
    file_index: FileIndex | None,
    dry_run: bool,
    full: bool,
    limit: int | None,
    retry: bool,
    tag: str | None,
    verbose: bool,
    cache_ttl: int,
    max_errors: int,
    reconnect_min: int,
    console: Console,
    jobs: int = 1,
    acct = None,
    search: str | None = None,
    addresses: tuple[str, ...] = (),
) -> tuple[int, int, int, bool]:
    """Pull messages from a single folder (only those matching the IMAP SEARCH `search`, and from/to one of `addresses`, if given).

    Returns (fetched, skipped, failed, aborted).
    """
    # Normalize folder name to server's canonical form
    canonical_folder = client.normalize_folder_name(src_folder)
    if canonical_folder != src_folder:
        echo(f"Folder: {src_folder} → {canonical_folder}")
        src_folder = canonical_folder
    else:
        echo(f"Folder: {src_folder}")

    count, uidvalidity = client.select_folder(src_folder, readonly=True)
    echo(f"Folder has {count:,} messages (UIDVALIDITY: {uidvalidity})")

    # Open uids.db for UID tracking
    uids_db: UidsDB | None = None
    syncs_db: SyncsDB | None = None
    pulled_uids: set[int] = set()
    sync_run_id: int | None = None

    if has_cfg:
        uids_db = get_uids_db(root)
        uids_db.connect()
        syncs_db = get_syncs_db(root)
        syncs_db.connect()
        # Check for UIDVALIDITY change
        stored_uidvalidity = uids_db.get_uidvalidity(account, src_folder)
        if stored_uidvalidity and stored_uidvalidity != uidvalidity:
            echo(style(f"UIDVALIDITY changed ({stored_uidvalidity} → {uidvalidity})", fg="yellow"))
            echo("  Previous pull records are invalid (UIDs reassigned by server)")
        # Get UIDs we've already pulled for this UIDVALIDITY
        pulled_uids = uids_db.get_pulled_uids(account, src_folder, uidvalidity)
        if pulled_uids:
            echo(f"Already pulled: {len(pulled_uids):,} UIDs (from uids.db)")

    # Get UIDs to fetch - use cached server_uids if available and fresh
    cached_server_uids: set[int] = set()
    cache_is_fresh = False
    if uids_db and uidvalidity:
        cached_server_uids = uids_db.get_server_uids(account, src_folder, uidvalidity)
        if cached_server_uids and cache_ttl > 0:
            folder_info = uids_db.get_server_folder_info(account, src_folder)
            if folder_info:
                _, _, last_checked_str = folder_info
                last_checked = datetime.fromisoformat(last_checked_str)
                cache_age_mins = (datetime.now() - last_checked).total_seconds() / 60
                cache_is_fresh = cache_age_mins < cache_ttl
                if not cache_is_fresh:
                    echo(f"UID cache expired ({cache_age_mins:.0f}m > {cache_ttl}m TTL)")

    # Determine which UIDs to fetch
    if retry:
        pending = syncs_db.get_pending_retries(account, src_folder) if syncs_db else []
        if not pending:
            echo(style("No failures to retry", fg="yellow"))
            if uids_db:
                uids_db.disconnect()
            if syncs_db:
                syncs_db.disconnect()
            return 0, 0, 0, False
        uids = [str(uid).encode() for uid, _ in pending]
        echo(f"Retrying {len(uids)} failed UIDs")
    elif search:
        echo(f"Searching server: {search}")
        matches = search_server_uids(client, uids_db, account, src_folder, uidvalidity, search)
        echo(f"Server has {len(matches):,} matching messages")
        uids = matches if full else [u for u in matches if int(u) not in pulled_uids]
    elif cached_server_uids and cache_is_fresh and not full:
        echo(f"Using cached server UIDs: {len(cached_server_uids):,}")
        unpulled = cached_server_uids - pulled_uids
        uids = [str(uid).encode() for uid in sorted(unpulled)]
        echo(f"Unpulled: {len(uids):,} UIDs")
    else:
        echo("Fetching UID list from server...")
        all_server_uids = client.search("ALL")
        echo(f"Server has {len(all_server_uids):,} messages")

        # Cache the UIDs for next time
        if uids_db and uidvalidity:
            uid_list = [(int(u), None) for u in all_server_uids]
            uids_db.record_server_uids(account, src_folder, uidvalidity, uid_list)
            uids_db.record_server_folder(account, src_folder, uidvalidity, len(all_server_uids))
            uids_db.record_server_state(account, src_folder, uidvalidity, client.fetch_state(all_server_uids))
            echo(f"Cached {len(all_server_uids):,} UIDs (TTL: {cache_ttl}m)")

        if full:
            echo("Full sync (--full) - will check all UIDs")
            uids = all_server_uids
        else:
            uids = [u for u in all_server_uids if int(u) not in pulled_uids]
            if len(uids) < len(all_server_uids):
                echo(f"Incremental sync: {len(uids):,} new UIDs to check")
            else:
                echo("Full sync (no prior pulls)")

    if addresses:
        uids = addressed_uids(client, uids, addresses)
        echo(f"From/to {', '.join(addresses)}: {len(uids):,}")

    if limit:
        uids = uids[:limit]

    total_candidates = len(uids)
    echo(f"Found {total_candidates} candidate messages")
    if jobs > 1 and total_candidates > 0:
        echo(f"Workers: {jobs}")
    echo()

    # Thread-safe counters
    lock = threading.Lock()
    counters = {"fetched": 0, "skipped": 0, "failed": 0, "consecutive_errors": 0}
    aborted_event = threading.Event()
    reconnect_count = 0
    total_for_loop = len(uids)

    # Start sync run record
    if syncs_db and not dry_run:
        sync_run_id = syncs_db.start_sync_run(
            operation="pull",
            account=account,
            folder=src_folder,
            total=total_for_loop,
        )

    # Write pull status file
    if has_cfg and not dry_run:
        write_sync_status("pull", account, src_folder, total_for_loop, 0, root)
        atexit.register(clear_sync_status, root)

    # Locks for thread-safe access
    failures: dict[int, Exception] = {}  # uid -> exception (for this run only)
    failures_lock = threading.Lock()
    file_index_lock = threading.Lock()

    def print_result(status: str, subj: str, detail: str | None = None):
        if status == "ok":
            console.print(f"  [green]✓[/] {subj}")
        elif status == "dry":
            console.print(f"  [dim]○ {subj}[/]")
        elif status == "skip":
            console.print(f"  [dim]· {subj}[/]")
        else:
            msg = f"  [red]✗[/] {subj}"
            if verbose and detail:
                msg += f" [dim red]: {detail[:60]}[/]"
            console.print(msg)

    def process_message(uid, worker_client, worker_uids_db, worker_syncs_db, progress, task):
        """Process a single message. Used by both single and multi-threaded modes."""
        if aborted_event.is_set():
            return

        uid_int = int(uid)

        if dry_run:
            with lock:
                counters["fetched"] += 1
            progress.advance(task)
            return

        # Fetch headers first
        try:
            info = worker_client.fetch_info(uid)
        except Exception as e:
            with lock:
                counters["failed"] += 1
                counters["consecutive_errors"] += 1
            if has_cfg:
                with failures_lock:
                    failures[uid_int] = e
                if worker_syncs_db and sync_run_id:
                    worker_syncs_db.record_message(
                        run_id=sync_run_id,
                        uid=uid_int,
                        result="failed",
                        error=str(e),
                    )
            if verbose:
                print_result("fail", f"UID {uid}", str(e))
            progress.advance(task)
            return

        subj = (info.subject or "(no subject)")[:60]

        # Fetch full message
        try:
            raw = worker_client.fetch_raw(uid)
            raw_hash = content_hash(raw)

            local_path: str | None = None
            existing_path = layout.get_path_by_content(raw) if has_cfg else None
            if existing_path:
                local_path = str(existing_path.relative_to(root))
                with lock:
                    counters["skipped"] += 1
                if verbose:
                    print_result("skip", subj)
            else:
                if has_cfg:
                    stored_path = layout.add_message(
                        message_id=info.message_id,
                        raw=raw,
                        folder=src_folder,
                        date=info.date,
                        from_addr=info.from_addr,
                        to_addr=info.to_addr,
                        cc_addr=info.cc_addr,
                        subject=info.subject,
                        source_uid=str(uid_int),
                    )
                    local_path = str(stored_path.relative_to(root)) if stored_path else None
                    if file_index and stored_path:
                        with file_index_lock:
                            file_index._index_file(stored_path)
                else:
                    storage.add_message(
                        message_id=info.message_id,
                        raw=raw,
                        date=info.date,
                        from_addr=info.from_addr,
                        to_addr=info.to_addr,
                        cc_addr=info.cc_addr,
                        subject=info.subject,
                        source_folder=src_folder,
                        source_uid=str(uid_int),
                        tags=[tag] if tag else None,
                    )
                with lock:
                    counters["fetched"] += 1
                if verbose:
                    print_result("ok", subj)

            if worker_uids_db:
                worker_uids_db.record_pull(
                    account=account,
                    folder=src_folder,
                    uidvalidity=uidvalidity,
                    uid=uid_int,
                    content_hash=raw_hash,
                    message_id=info.message_id or None,
                    local_path=local_path,
                )

            if worker_syncs_db and sync_run_id:
                result = "skipped" if existing_path else "fetched"
                worker_syncs_db.record_message(
                    run_id=sync_run_id,
                    uid=uid_int,
                    result=result,
                    path=local_path,
                    content_hash=raw_hash,
                    message_id=info.message_id or None,
                )

            with failures_lock:
                if uid_int in failures:
                    del failures[uid_int]

            with lock:
                counters["consecutive_errors"] = 0

        except Exception as e:
            with lock:
                counters["failed"] += 1
                counters["consecutive_errors"] += 1
            if has_cfg and not dry_run:
                with failures_lock:
                    failures[uid_int] = e
                if worker_syncs_db and sync_run_id:
                    worker_syncs_db.record_message(
                        run_id=sync_run_id,
                        uid=uid_int,
                        result="failed",
                        error=str(e),
                        message_id=info.message_id or None,
                    )
            if verbose:
                print_result("fail", subj, str(e))

        progress.advance(task)

        if has_cfg and not dry_run:
            update_sync_progress(
                completed=counters["fetched"] + counters["skipped"] + counters["failed"],
                skipped=counters["skipped"],
                failed=counters["failed"],
                current_subject=subj,
                root=root,
            )
            if worker_syncs_db and sync_run_id:
                worker_syncs_db.update_sync_run(
                    sync_run_id,
                    fetched=counters["fetched"],
                    skipped=counters["skipped"],
                    failed=counters["failed"],
                )
            # Commit to make index visible to web UI immediately
            if file_index:
                with file_index_lock:
                    file_index.conn.commit()

    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]Pulling"),
        BarColumn(),
        TaskProgressColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        TextColumn("ETA"),
        TimeRemainingColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("pull", total=total_for_loop)

        if jobs == 1:
            # Single-threaded mode with reconnection support
            msgs_since_reconnect = 0
            for uid in uids:
                if aborted_event.is_set():
                    break

                process_message(uid, client, uids_db, syncs_db, progress, task)
                msgs_since_reconnect += 1

                # Check for abort condition (reconnection logic)
                if counters["consecutive_errors"] >= max_errors:
                    if reconnect_min > 0 and (reconnect_count == 0 or msgs_since_reconnect >= reconnect_min):
                        console.print(f"\n[bold yellow]Connection issue: {counters['consecutive_errors']} consecutive errors. Reconnecting...[/]")
                        try:
                            client.reconnect(src_user, src_password)
                            client.select_folder(src_folder, readonly=True)
                            counters["consecutive_errors"] = 0
                            msgs_since_reconnect = 0
                            reconnect_count += 1
                            console.print(f"[green]Reconnected successfully (attempt #{reconnect_count})[/]")
                        except Exception as reconn_err:
                            console.print(f"[bold red]Reconnect failed: {reconn_err}[/]")
                            aborted_event.set()
                    else:
                        console.print(f"\n[bold red]Aborting: {counters['consecutive_errors']} consecutive errors (connection stale)[/]")
                        aborted_event.set()
        else:
            # Multi-threaded mode
            # Distribute UIDs across worker queues
            work_queues: list[Queue] = [Queue() for _ in range(jobs)]
            for i, uid in enumerate(uids):
                work_queues[i % jobs].put(uid)

            def worker_thread(worker_id: int, queue: Queue):
                """Worker thread: create connection, process queue."""
                # Create IMAP connection for this worker
                if worker_id == 0:
                    worker_client = client  # Reuse main client
                else:
                    if has_cfg and acct and acct.host:
                        worker_client = IMAPClient(acct.host, acct.port)
                    else:
                        worker_client = get_imap_client(acct.type if acct else "imap")
                    worker_client.connect(src_user, src_password)
                    worker_client.select_folder(src_folder, readonly=True)

                # Create DB connections for this worker (SQLite connections aren't thread-safe)
                worker_uids_db = None
                worker_syncs_db = None
                if has_cfg and not dry_run:
                    worker_uids_db = get_uids_db(root)
                    worker_uids_db.connect()
                    worker_syncs_db = get_syncs_db(root)
                    worker_syncs_db.connect()

                try:
                    while not queue.empty() and not aborted_event.is_set():
                        try:
                            uid = queue.get_nowait()
                            process_message(uid, worker_client, worker_uids_db, worker_syncs_db, progress, task)
                        except Exception:
                            break  # Queue empty
                finally:
                    # Cleanup worker resources
                    if worker_uids_db:
                        worker_uids_db.disconnect()
                    if worker_syncs_db:
                        worker_syncs_db.disconnect()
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

    # Extract final counts
    fetched = counters["fetched"]
    skipped = counters["skipped"]
    failed = counters["failed"]
    aborted = aborted_event.is_set()

    # Clear sync status
    if has_cfg and not dry_run:
        clear_sync_status(root)

    # End sync run
    if syncs_db and sync_run_id:
        if aborted:
            run_status = "aborted"
            reconn_note = f", {reconnect_count} reconnects" if reconnect_count > 0 else ""
            error_msg = f"{counters['consecutive_errors']} consecutive errors (connection stale{reconn_note})"
        else:
            run_status = "completed"
            error_msg = None
        syncs_db.update_sync_run(sync_run_id, fetched=fetched, skipped=skipped, failed=failed)
        syncs_db.end_sync_run(sync_run_id, run_status, error_msg)

    # Print summary for this folder
    echo()
    if dry_run:
        echo(f"Would fetch: {fetched}")
    else:
        echo(f"Fetched: {fetched}")
        if skipped:
            echo(f"Skipped (duplicate): {skipped}")
        if uids_db:
            pulled_count = uids_db.get_pulled_count(account, src_folder, uidvalidity)
            echo(f"Pulled UIDs tracked: {pulled_count:,}")
    if reconnect_count > 0:
        echo(f"Reconnects: {reconnect_count}")
    if failed:
        echo(style(f"Failed: {failed}", fg="red"))
        if has_cfg and not dry_run:
            echo("  Retry with: eml pull " + account + " -f '" + src_folder + "' --retry")
    if aborted:
        echo(style("Note: Aborted due to connection issues. Retry later.", fg="yellow"))

    # Cleanup per-folder resources
    if uids_db:
        uids_db.disconnect()
    if syncs_db:
        syncs_db.disconnect()

    return fetched, skipped, failed, aborted


@click.command(no_args_is_help=True)
@require_init
@option('-a', '--address', multiple=True, help="Only pull messages from, to, cc'ing or bcc'ing this address, or delivered to it by Bcc or a list (repeatable; `@example.org` = a whole domain; matched on the headers here, not by the server's SEARCH; with -s, both must match)")
@option('-b', '--batch', 'checkpoint_interval', default=100, help="Save progress every N messages")
@option('-e', '--max-errors', default=5, help="Consecutive errors before reconnect/abort (default 5)")
@option('-f', '--folder', type=str, multiple=True, help="Folder(s) to pull (default: all folders)")
@option('-F', '--full', is_flag=True, help="Ignore cached UIDs, check all messages")
@option('-j', '--jobs', type=int, default=1, help="Parallel connections (default 1)")
@option('-l', '--limit', type=int, help="Max emails to fetch (per folder)")
@option('-n', '--dry-run', is_flag=True, help="Show what would be fetched")
@option('-p', '--password', help="IMAP password (overrides account)")
@option('-R', '--reconnect-min', default=100, help="Min msgs after reconnect before allowing another (0=disable)")
@option('-r', '--retry', is_flag=True, help="Retry previously failed UIDs only")
@option('-s', '--search', help='Only pull messages matching this IMAP SEARCH (e.g. \'FROM "x@example.org"\'; Gmail: \'X-GM-RAW "<Gmail search>"\'). Servers differ: Gmail matches whole words, Yahoo stops at 1,000 results')
@tag_option
@option('-T', '--cache-ttl', type=int, default=60, help="UID cache TTL in minutes (default 60, 0 = always refresh)")
@option('-u', '--user', help="IMAP username (overrides account)")
@option('-v', '--verbose', is_flag=True, help="Show each message")
@argument('account', required=False)
def pull(
    address: tuple[str, ...],
    cache_ttl: int,
    checkpoint_interval: int,
    max_errors: int,
    folder: tuple[str, ...],
    full: bool,
    jobs: int,
    limit: int | None,
    dry_run: bool,
    password: str | None,
    reconnect_min: int,
    retry: bool,
    search: str | None,
    tag: str | None,
    user: str | None,
    verbose: bool,
    account: str | None,
):
    """Pull emails from IMAP to local storage.

    By default, pulls from all folders. Use -f to pull specific folder(s).

    If ACCOUNT is omitted and exactly one pull-eligible account exists, it will be used.

    \b
    Examples:
      eml pull                            # Auto-select if one pull-eligible account
      eml pull gmail                      # Pull all folders
      eml pull gmail -f INBOX -f Sent     # Pull INBOX and Sent
      eml pull y/user -f INBOX -l 100     # Pull first 100 from INBOX
      eml pull gmail -n                   # Dry run
      eml pull gmail -f "[Gmail]/All Mail" -a me@example.org   # Only mail to, from or cc'ing me@example.org
      eml pull gmail -f "[Gmail]/All Mail" -s 'X-GM-RAW "label:x OR to:me@example.org"'   # Gmail's own search
      eml pull gmail -f my-label                             # A Gmail label is a folder
    """
    # One IMAP SEARCH for both filters (criteria in sequence must all match)

    # Auto-select account if not provided
    if not account:
        eligible = get_eligible_accounts("pull")
        if len(eligible) == 0:
            err("No pull-eligible accounts configured.")
            err("  eml account add g/user gmail user@example.com")
            sys.exit(1)
        elif len(eligible) == 1:
            account = eligible[0][0]
            echo(f"Using account: {account}")
        else:
            err("Multiple pull-eligible accounts found. Specify one:")
            for name, acct in eligible:
                mode_info = f" [{acct.mode}]" if acct.mode != "both" else ""
                err(f"  {name}{mode_info}")
            sys.exit(1)

    # Look up account
    acct = get_account_any(account)
    if not acct:
        err(f"Account '{account}' not found.")
        err("Available accounts: eml accounts")
        err("Add an account: eml account add <name> <type> <user> -p <password>")
        err("Example: eml account add y yahoo user@yahoo.com -p 'app-password'")
        sys.exit(1)

    # Check account mode restriction
    if hasattr(acct, 'mode') and acct.mode == "push":
        err(f"Account '{account}' is configured as push-only.")
        err("Use a different account, or update with: eml account add --pull-only ...")
        sys.exit(1)

    src_type = acct.type
    src_user = user or acct.user
    src_password = password or acct.password

    # Check for config
    root = find_eml_root()
    has_cfg = root and has_config(root)

    # Check if another pull is already running (allow concurrent push)
    if has_cfg and not dry_run:
        existing = read_sync_status(root)
        if existing and existing.get("operation") == "pull":
            pid = existing.get("pid")
            acct_name = existing.get("account", "?")
            fldr = existing.get("folder", "?")
            err(f"Another pull is already running: {acct_name}/{fldr} [PID {pid}]")
            err(f"Wait for it to finish or kill it with: kill {pid}")
            sys.exit(1)

    # Create IMAP client
    if has_cfg and isinstance(acct, AccountConfig) and acct.host:
        client = IMAPClient(acct.host, acct.port)
    else:
        client = get_imap_client(src_type)

    echo(f"Source: {src_type} ({src_user})")
    if has_cfg:
        echo(f"Layout: {load_config(root).layout}")
    if dry_run:
        echo(style("DRY RUN - no changes will be made", fg="yellow"))
    echo()

    # Initialize shared resources (layout, file_index, storage)
    layout = None
    storage = None
    file_index: FileIndex | None = None
    console = Console()

    try:
        echo("Connecting to IMAP server...", nl=False)
        client.connect(src_user, src_password)
        echo(" done")

        if has_cfg:
            layout = get_storage_layout(root) if not dry_run else None
            if not dry_run:
                eml_dir = root / ".eml"
                file_index = FileIndex(eml_dir)
                # In parallel mode, allow cross-thread access (we use a lock)
                file_index.connect(check_same_thread=(jobs == 1))
        else:
            msgs_path = get_msgs_db_path()
            storage = MessageStorage(msgs_path)
            if not dry_run:
                storage.connect()

        # Determine which folders to pull
        if folder:
            # One or more folders specified with -f
            folders_to_pull = list(folder)
        else:
            # No -f: pull all selectable folders
            echo("Listing folders...", nl=False)
            folders_to_pull = []
            for flags, _, name, count in client.list_folders():
                if "\\Noselect" not in flags:
                    folders_to_pull.append(name)
            echo(f" found {len(folders_to_pull)} folders")

        # Track totals across all folders
        totals_lock = threading.Lock()
        totals = {"fetched": 0, "skipped": 0, "failed": 0, "aborted": False}

        if jobs == 1:
            # Sequential folder processing - use existing pull_folder
            for folder_idx, src_folder in enumerate(folders_to_pull):
                if len(folders_to_pull) > 1:
                    echo()
                    echo(style(f"=== Folder {folder_idx + 1}/{len(folders_to_pull)}: {src_folder} ===", bold=True))

                fetched, skipped, failed, aborted = pull_folder(
                    client=client,
                    src_folder=src_folder,
                    account=account,
                    src_user=src_user,
                    src_password=src_password,
                    root=root,
                    has_cfg=has_cfg,
                    layout=layout,
                    storage=storage,
                    file_index=file_index,
                    dry_run=dry_run,
                    full=full,
                    limit=limit,
                    retry=retry,
                    tag=tag,
                    verbose=verbose,
                    cache_ttl=cache_ttl,
                    max_errors=max_errors,
                    reconnect_min=reconnect_min,
                    console=console,
                    jobs=1,
                    acct=acct,
                    search=search,
                    addresses=address,
                )
                totals["fetched"] += fetched
                totals["skipped"] += skipped
                totals["failed"] += failed
                if aborted:
                    totals["aborted"] = True
                    break

        else:
            # Parallel processing with work-stealing queue (ScanTask/FetchTask)
            import time
            num_workers = min(jobs, len(folders_to_pull))
            batch_size = 50  # Messages per FetchTask

            # Work queue: ScanTask or FetchTask
            work_queue: Queue[ScanTask | FetchTask] = Queue()

            # Initially populate with scan tasks
            for i, folder_name in enumerate(folders_to_pull):
                work_queue.put(ScanTask(folder=folder_name, folder_idx=i))

            # Shared state for TUI
            worker_states: list[WorkerState] = [WorkerState(worker_id=i) for i in range(num_workers)]
            completed_folders: list[FolderResult] = []
            state_lock = threading.Lock()

            # Track folder batch completion: folder -> {total_batches, completed, fetched, skipped, failed}
            folder_progress: dict[str, dict] = {}
            folder_progress_lock = threading.Lock()

            # Track active scans to prevent premature worker exit
            scans_remaining = len(folders_to_pull)
            scans_lock = threading.Lock()

            # Shared locks for thread safety
            file_index_lock = threading.Lock()
            failures: dict[str, dict[int, Exception]] = {}  # folder -> {uid -> exception}
            failures_lock = threading.Lock()

            def make_display():
                """Generate Rich display for TUI."""
                # Completed folders (last N)
                completed_table = Table.grid(padding=(0, 2))
                completed_table.add_column("Status", width=3)
                completed_table.add_column("Folder", width=30)
                completed_table.add_column("Stats", width=40)

                with state_lock:
                    for result in completed_folders[-10:]:
                        stats_parts = []
                        if result.fetched:
                            stats_parts.append(f"[green]{result.fetched} fetched[/]")
                        if result.skipped:
                            stats_parts.append(f"[dim]{result.skipped} skipped[/]")
                        if result.failed:
                            stats_parts.append(f"[red]{result.failed} failed[/]")
                        if not stats_parts:
                            stats_parts.append("[dim]0 new[/]")
                        completed_table.add_row(
                            "[green]✓[/]",
                            result.folder[:30],
                            " ".join(stats_parts)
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
                        if ws.status == "fetching" and ws.total > 0:
                            pct = ws.progress * 100 // ws.total if ws.total else 0
                            bar_len = 15
                            filled = pct * bar_len // 100
                            bar = "━" * filled + "╸" + "─" * (bar_len - filled - 1)
                            progress_str = f"[cyan]{bar}[/] {ws.progress}/{ws.total}"
                        elif ws.status == "scanning":
                            progress_str = "[dim]checking UIDs...[/]"

                        status_color = {
                            "starting": "yellow",
                            "scanning": "blue",
                            "fetching": "cyan",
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

                return Group(completed_table, "", active_table)

            def scan_folder_for_uids(worker_client: IMAPClient, src_folder: str, worker_uids_db, worker_syncs_db):
                """Scan folder and return (uids_to_fetch, uidvalidity). Does not fetch messages."""
                # Normalize folder name
                canonical_folder = worker_client.normalize_folder_name(src_folder)
                folder_name = canonical_folder if canonical_folder else src_folder

                count, uidvalidity = worker_client.select_folder(folder_name, readonly=True)

                # Get already-pulled UIDs
                pulled_uids: set[int] = set()
                if worker_uids_db:
                    pulled_uids = worker_uids_db.get_pulled_uids(account, folder_name, uidvalidity)

                # Check cache
                cached_server_uids: set[int] = set()
                cache_is_fresh = False
                if worker_uids_db and uidvalidity:
                    cached_server_uids = worker_uids_db.get_server_uids(account, folder_name, uidvalidity)
                    if cached_server_uids and cache_ttl > 0:
                        folder_info = worker_uids_db.get_server_folder_info(account, folder_name)
                        if folder_info:
                            _, _, last_checked_str = folder_info
                            last_checked = datetime.fromisoformat(last_checked_str)
                            cache_age_mins = (datetime.now() - last_checked).total_seconds() / 60
                            cache_is_fresh = cache_age_mins < cache_ttl

                # Determine UIDs to fetch
                if retry:
                    pending = worker_syncs_db.get_pending_retries(account, folder_name) if worker_syncs_db else []
                    uids = [str(uid).encode() for uid, _ in pending]
                elif search:
                    matches = search_server_uids(worker_client, worker_uids_db, account, folder_name, uidvalidity, search)
                    uids = matches if full else [u for u in matches if int(u) not in pulled_uids]
                elif cached_server_uids and cache_is_fresh and not full:
                    unpulled = cached_server_uids - pulled_uids
                    uids = [str(uid).encode() for uid in sorted(unpulled)]
                else:
                    all_server_uids = worker_client.search("ALL")
                    # Cache for next time
                    if worker_uids_db and uidvalidity:
                        uid_list = [(int(u), None) for u in all_server_uids]
                        worker_uids_db.record_server_uids(account, folder_name, uidvalidity, uid_list)
                        worker_uids_db.record_server_folder(account, folder_name, uidvalidity, len(all_server_uids))
                        worker_uids_db.record_server_state(account, folder_name, uidvalidity, worker_client.fetch_state(all_server_uids))
                    if full:
                        uids = all_server_uids
                    else:
                        uids = [u for u in all_server_uids if int(u) not in pulled_uids]

                if address:
                    uids = addressed_uids(worker_client, uids, address)

                if limit:
                    uids = uids[:limit]

                return folder_name, uids, uidvalidity

            def fetch_single_message(
                worker_client: IMAPClient,
                uid: bytes,
                src_folder: str,
                uidvalidity: int,
                worker_uids_db,
                worker_syncs_db,
                sync_run_id: int | None,
            ) -> tuple[str, bool]:
                """Fetch a single message. Returns (result_type, success) where result_type is 'fetched', 'skipped', or 'failed'."""
                uid_int = int(uid)

                if dry_run:
                    return "fetched", True

                try:
                    info = worker_client.fetch_info(uid)
                except Exception as e:
                    with failures_lock:
                        if src_folder not in failures:
                            failures[src_folder] = {}
                        failures[src_folder][uid_int] = e
                    return "failed", False

                try:
                    raw = worker_client.fetch_raw(uid)
                    raw_hash = content_hash(raw)

                    local_path: str | None = None
                    existing_path = layout.get_path_by_content(raw) if has_cfg and layout else None
                    if existing_path:
                        local_path = str(existing_path.relative_to(root))
                        result_type = "skipped"
                    else:
                        if has_cfg and layout:
                            stored_path = layout.add_message(
                                message_id=info.message_id,
                                raw=raw,
                                folder=src_folder,
                                date=info.date,
                                from_addr=info.from_addr,
                                to_addr=info.to_addr,
                                cc_addr=info.cc_addr,
                                subject=info.subject,
                                source_uid=str(uid_int),
                            )
                            local_path = str(stored_path.relative_to(root)) if stored_path else None
                            if file_index and stored_path:
                                with file_index_lock:
                                    file_index._index_file(stored_path)
                        elif storage:
                            storage.add_message(
                                message_id=info.message_id,
                                raw=raw,
                                date=info.date,
                                from_addr=info.from_addr,
                                to_addr=info.to_addr,
                                cc_addr=info.cc_addr,
                                subject=info.subject,
                                source_folder=src_folder,
                                source_uid=str(uid_int),
                                tags=[tag] if tag else None,
                            )
                        result_type = "fetched"

                    if worker_uids_db:
                        worker_uids_db.record_pull(
                            account=account,
                            folder=src_folder,
                            uidvalidity=uidvalidity,
                            uid=uid_int,
                            content_hash=raw_hash,
                            message_id=info.message_id or None,
                            local_path=local_path,
                        )

                    # Remove from failures if previously failed
                    with failures_lock:
                        if src_folder in failures and uid_int in failures[src_folder]:
                            del failures[src_folder][uid_int]

                    return result_type, True

                except Exception as e:
                    with failures_lock:
                        if src_folder not in failures:
                            failures[src_folder] = {}
                        failures[src_folder][uid_int] = e
                    return "failed", False

            def worker_thread(worker_id: int):
                """Worker: process ScanTasks and FetchTasks from queue."""
                nonlocal scans_remaining
                ws = worker_states[worker_id]
                worker_client = None
                current_folder: str | None = None

                # Per-worker DB connections
                worker_uids_db = None
                worker_syncs_db = None

                try:
                    # Create IMAP connection
                    ws.status = "starting"
                    if worker_id == 0:
                        worker_client = client
                    else:
                        if has_cfg and acct and acct.host:
                            worker_client = IMAPClient(acct.host, acct.port)
                        else:
                            worker_client = get_imap_client(acct.type if acct else "imap")
                        worker_client.connect(src_user, src_password)

                    # Create DB connections (even for dry_run, to use cached UIDs)
                    if has_cfg:
                        worker_uids_db = get_uids_db(root)
                        worker_uids_db.connect()
                        if not dry_run:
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
                            if work_queue.empty() and all_scans_done:
                                break
                            continue

                        if isinstance(task, ScanTask):
                            # SCAN: determine UIDs to fetch for this folder
                            ws.status = "scanning"
                            ws.folder = task.folder
                            ws.progress = 0
                            ws.total = 0

                            try:
                                folder_name, uids, uidvalidity = scan_folder_for_uids(
                                    worker_client, task.folder, worker_uids_db, worker_syncs_db
                                )
                                current_folder = folder_name

                                if not uids:
                                    # No messages to fetch - folder done
                                    with state_lock:
                                        completed_folders.append(FolderResult(
                                            folder=folder_name,
                                            fetched=0,
                                            skipped=0,
                                            failed=0,
                                            total_candidates=0,
                                        ))
                                else:
                                    # Split into batches and enqueue FetchTasks
                                    batches = [uids[i:i + batch_size] for i in range(0, len(uids), batch_size)]
                                    total_batches = len(batches)

                                    with folder_progress_lock:
                                        folder_progress[folder_name] = {
                                            "total_batches": total_batches,
                                            "completed": 0,
                                            "fetched": 0,
                                            "skipped": 0,
                                            "failed": 0,
                                            "total_msgs": len(uids),
                                            "uidvalidity": uidvalidity,
                                        }

                                    for batch_idx, batch in enumerate(batches):
                                        work_queue.put(FetchTask(
                                            folder=folder_name,
                                            folder_idx=task.folder_idx,
                                            uids=batch,
                                            uidvalidity=uidvalidity,
                                            batch_idx=batch_idx,
                                            total_batches=total_batches,
                                        ))

                            except Exception as e:
                                # Scan failed - mark folder as failed
                                with state_lock:
                                    completed_folders.append(FolderResult(
                                        folder=task.folder,
                                        fetched=0,
                                        skipped=0,
                                        failed=1,
                                        total_candidates=0,
                                    ))
                            finally:
                                # Mark scan as done so workers know when all scans complete
                                with scans_lock:
                                    scans_remaining -= 1

                        elif isinstance(task, FetchTask):
                            # FETCH: fetch batch of messages
                            ws.status = "fetching"
                            ws.folder = task.folder
                            ws.progress = 0
                            ws.total = len(task.uids)
                            ws.fetched = 0
                            ws.skipped = 0

                            # SELECT folder if needed
                            if current_folder != task.folder:
                                worker_client.select_folder(task.folder, readonly=True)
                                current_folder = task.folder

                            batch_fetched = 0
                            batch_skipped = 0
                            batch_failed = 0

                            for uid in task.uids:
                                result_type, success = fetch_single_message(
                                    worker_client,
                                    uid,
                                    task.folder,
                                    task.uidvalidity,
                                    worker_uids_db,
                                    worker_syncs_db,
                                    None,  # sync_run_id - skip for now in parallel mode
                                )
                                if result_type == "fetched":
                                    batch_fetched += 1
                                    ws.fetched += 1
                                elif result_type == "skipped":
                                    batch_skipped += 1
                                    ws.skipped += 1
                                else:
                                    batch_failed += 1
                                ws.progress += 1

                            # Update folder progress
                            folder_done = False
                            with folder_progress_lock:
                                if task.folder in folder_progress:
                                    fp = folder_progress[task.folder]
                                    fp["completed"] += 1
                                    fp["fetched"] += batch_fetched
                                    fp["skipped"] += batch_skipped
                                    fp["failed"] += batch_failed

                                    if fp["completed"] >= fp["total_batches"]:
                                        folder_done = True
                                        folder_result = FolderResult(
                                            folder=task.folder,
                                            fetched=fp["fetched"],
                                            skipped=fp["skipped"],
                                            failed=fp["failed"],
                                            total_candidates=fp["total_msgs"],
                                        )

                            if folder_done:
                                with state_lock:
                                    completed_folders.append(folder_result)
                                with totals_lock:
                                    totals["fetched"] += folder_result.fetched
                                    totals["skipped"] += folder_result.skipped
                                    totals["failed"] += folder_result.failed

                        ws.status = "idle"
                        ws.folder = ""

                except Exception as e:
                    ws.status = "failed"
                finally:
                    ws.status = "done"
                    # Cleanup
                    if worker_uids_db:
                        worker_uids_db.disconnect()
                    if worker_syncs_db:
                        worker_syncs_db.disconnect()
                    if worker_id > 0 and worker_client:
                        try:
                            worker_client.disconnect()
                        except Exception:
                            pass

            # Run with Live TUI
            echo(f"Parallel pull: {len(folders_to_pull)} folders, {num_workers} workers")
            echo()

            with Live(make_display(), refresh_per_second=4, console=console) as live:
                threads = []
                for i in range(num_workers):
                    t = threading.Thread(target=worker_thread, args=(i,), daemon=True)
                    t.start()
                    threads.append(t)

                # Update display while workers run
                while any(t.is_alive() for t in threads):
                    live.update(make_display())
                    time.sleep(0.25)

                for t in threads:
                    t.join()

        total_fetched = totals["fetched"]
        total_skipped = totals["skipped"]
        total_failed = totals["failed"]
        any_aborted = totals["aborted"]

        # Print grand total if multiple folders
        if len(folders_to_pull) > 1:
            echo()
            echo(style("=== Summary ===", bold=True))
            echo(f"Total fetched: {total_fetched}")
            if total_skipped:
                echo(f"Total skipped: {total_skipped}")
            if total_failed:
                echo(style(f"Total failed: {total_failed}", fg="red"))
            if has_cfg and layout:
                echo(f"Total in storage: {layout.count():,}")


        # Cleanup shared resources
        if not dry_run:
            if file_index:
                file_index.conn.commit()
                file_index.disconnect()
            if has_cfg and layout and hasattr(layout, 'disconnect'):
                layout.disconnect()
            elif not has_cfg and storage:
                storage.disconnect()

        if any_aborted:
            sys.exit(1)

    except ConnectionRefusedError as e:
        err(f"Connection refused: {e}")
        err(f"  Check that the IMAP server '{client.host}:{client.port}' is accessible")
        err("  Common issues: firewall blocking, wrong port, server down")
        sys.exit(1)
    except TimeoutError as e:
        err(f"Connection timed out: {e}")
        err(f"  Server '{client.host}:{client.port}' is not responding")
        err("  Check network connectivity and server status")
        sys.exit(1)
    except Exception as e:
        error_str = str(e)
        err(f"Error: {e}")
        if "authentication" in error_str.lower() or "login" in error_str.lower():
            err("  Authentication failed - check username and password")
            err("  For Yahoo: ensure you're using an app-specific password")
            err("  For Gmail: enable less secure apps or use OAuth")
        elif "not connected" in error_str.lower():
            err("  IMAP connection was lost or never established")
            err("  Check network connectivity and retry")
        elif "folder" in error_str.lower() and "not found" in error_str.lower():
            err(f"  The folder does not exist on this server")
            err("  Use 'eml folders <account>' to list available folders")
        elif "rate" in error_str.lower() or "limit" in error_str.lower():
            err("  Rate limited by server - wait and retry later")
        elif "ssl" in error_str.lower() or "tls" in error_str.lower():
            err("  SSL/TLS connection error")
            err("  Check that the server supports encrypted connections")
        sys.exit(1)
    finally:
        client.disconnect()
