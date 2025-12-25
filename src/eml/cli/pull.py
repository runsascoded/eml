"""Pull command for fetching emails from IMAP."""

import atexit
import sys
from datetime import datetime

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

from ..config import AccountConfig, PullFailure, find_eml_root, load_config, load_failures, save_failures, get_failures_path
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
    get_imap_client,
    get_storage_layout,
    has_config,
    read_sync_status,
    require_init,
    tag_option,
    update_sync_progress,
    write_sync_status,
)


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
) -> tuple[int, int, int, bool]:
    """Pull messages from a single folder.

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
        # Check for UIDVALIDITY change
        stored_uidvalidity = uids_db.get_uidvalidity(account, src_folder)
        if stored_uidvalidity and stored_uidvalidity != uidvalidity:
            echo(style(f"UIDVALIDITY changed ({stored_uidvalidity} → {uidvalidity})", fg="yellow"))
            echo("  Previous pull records are invalid (UIDs reassigned by server)")
        # Get UIDs we've already pulled for this UIDVALIDITY
        pulled_uids = uids_db.get_pulled_uids(account, src_folder, uidvalidity)
        if pulled_uids:
            echo(f"Already pulled: {len(pulled_uids):,} UIDs (from uids.db)")

    # Load previous failures for this account/folder
    failures = {}
    if has_cfg and not dry_run:
        failures = load_failures(account, src_folder, root)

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
        if not failures:
            echo(style("No failures to retry", fg="yellow"))
            if uids_db:
                uids_db.disconnect()
            return 0, 0, 0, False
        uids = [str(uid).encode() for uid in sorted(failures.keys())]
        echo(f"Retrying {len(uids)} failed UIDs")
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

    if limit:
        uids = uids[:limit]

    total_candidates = len(uids)
    echo(f"Found {total_candidates} candidate messages")
    echo()

    fetched = 0
    skipped = 0
    failed = 0
    consecutive_errors = 0
    msgs_since_reconnect = 0
    reconnect_count = 0
    aborted = False
    total_for_loop = len(uids)

    # Start sync run record
    if has_cfg and not dry_run:
        syncs_db = get_syncs_db(root)
        syncs_db.connect()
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

        for i, uid in enumerate(uids):
            uid_int = int(uid)

            if dry_run:
                fetched += 1
                progress.advance(task)
                continue

            # Fetch headers first
            try:
                info = client.fetch_info(uid)
            except Exception as e:
                failed += 1
                consecutive_errors += 1
                if has_cfg:
                    failures[uid_int] = e
                    if syncs_db and sync_run_id:
                        syncs_db.record_message(
                            run_id=sync_run_id,
                            uid=uid_int,
                            result="failed",
                            error=str(e),
                        )
                if verbose:
                    print_result("fail", f"UID {uid}", str(e))
                progress.advance(task)
                if consecutive_errors >= max_errors:
                    if reconnect_min > 0 and (reconnect_count == 0 or msgs_since_reconnect >= reconnect_min):
                        console.print(f"\n[bold yellow]Connection issue: {consecutive_errors} consecutive errors. Reconnecting...[/]")
                        try:
                            client.reconnect(src_user, src_password)
                            client.select_folder(src_folder, readonly=True)
                            consecutive_errors = 0
                            msgs_since_reconnect = 0
                            reconnect_count += 1
                            console.print(f"[green]Reconnected successfully (attempt #{reconnect_count})[/]")
                        except Exception as reconn_err:
                            console.print(f"[bold red]Reconnect failed: {reconn_err}[/]")
                            aborted = True
                            break
                    else:
                        console.print(f"\n[bold red]Aborting: {consecutive_errors} consecutive errors (connection stale)[/]")
                        aborted = True
                        break
                continue

            subj = (info.subject or "(no subject)")[:60]

            # Fetch full message
            try:
                raw = client.fetch_raw(uid)
                raw_hash = content_hash(raw)

                local_path: str | None = None
                existing_path = layout.get_path_by_content(raw) if has_cfg else None
                if existing_path:
                    local_path = str(existing_path.relative_to(root))
                    skipped += 1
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
                    fetched += 1
                    if verbose:
                        print_result("ok", subj)

                if uids_db:
                    uids_db.record_pull(
                        account=account,
                        folder=src_folder,
                        uidvalidity=uidvalidity,
                        uid=uid_int,
                        content_hash=raw_hash,
                        message_id=info.message_id or None,
                        local_path=local_path,
                    )

                if syncs_db and sync_run_id:
                    result = "skipped" if existing_path else "fetched"
                    syncs_db.record_message(
                        run_id=sync_run_id,
                        uid=uid_int,
                        result=result,
                        path=local_path,
                        content_hash=raw_hash,
                        message_id=info.message_id or None,
                    )

                if uid_int in failures:
                    del failures[uid_int]

                consecutive_errors = 0
                msgs_since_reconnect += 1

            except Exception as e:
                failed += 1
                consecutive_errors += 1
                if has_cfg and not dry_run:
                    failures[uid_int] = e
                    if syncs_db and sync_run_id:
                        syncs_db.record_message(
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
                    completed=fetched + skipped + failed,
                    skipped=skipped,
                    failed=failed,
                    current_subject=subj,
                    root=root,
                )
                if syncs_db and sync_run_id:
                    syncs_db.update_sync_run(
                        sync_run_id,
                        fetched=fetched,
                        skipped=skipped,
                        failed=failed,
                    )
                # Commit to make index visible to web UI immediately
                if file_index:
                    file_index.conn.commit()

            if consecutive_errors >= max_errors:
                if reconnect_min > 0 and (reconnect_count == 0 or msgs_since_reconnect >= reconnect_min):
                    console.print(f"\n[bold yellow]Connection issue: {consecutive_errors} consecutive errors. Reconnecting...[/]")
                    try:
                        client.reconnect(src_user, src_password)
                        client.select_folder(src_folder, readonly=True)
                        consecutive_errors = 0
                        msgs_since_reconnect = 0
                        reconnect_count += 1
                        console.print(f"[green]Reconnected successfully (attempt #{reconnect_count})[/]")
                    except Exception as reconn_err:
                        console.print(f"[bold red]Reconnect failed: {reconn_err}[/]")
                        aborted = True
                        break
                else:
                    console.print(f"\n[bold red]Aborting: {consecutive_errors} consecutive errors (connection stale)[/]")
                    aborted = True
                    break

    # Clear sync status
    if has_cfg and not dry_run:
        clear_sync_status(root)

    # End sync run
    if syncs_db and sync_run_id:
        if aborted:
            run_status = "aborted"
            reconn_note = f", {reconnect_count} reconnects" if reconnect_count > 0 else ""
            error_msg = f"{consecutive_errors} consecutive errors (connection stale{reconn_note})"
        else:
            run_status = "completed"
            error_msg = None
        syncs_db.update_sync_run(sync_run_id, fetched=fetched, skipped=skipped, failed=failed)
        syncs_db.end_sync_run(sync_run_id, run_status, error_msg)

    # Save failures
    if has_cfg and not dry_run:
        failure_records = {}
        for uid, exc in failures.items():
            if hasattr(exc, 'error') and hasattr(exc, 'uid'):
                failure_records[uid] = PullFailure(uid=uid, error=exc.error)
            else:
                failure_records[uid] = PullFailure(uid=uid, error=str(exc))
        save_failures(account, src_folder, failure_records, root)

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
            failures_path = get_failures_path(account, src_folder, root)
            echo(f"  Failures logged: {failures_path}")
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
@option('-b', '--batch', 'checkpoint_interval', default=100, help="Save progress every N messages")
@option('-e', '--max-errors', default=5, help="Consecutive errors before reconnect/abort (default 5)")
@option('-f', '--folder', type=str, multiple=True, help="Folder(s) to pull (default: all folders)")
@option('-F', '--full', is_flag=True, help="Ignore sync-state, fetch all messages")
@option('-l', '--limit', type=int, help="Max emails to fetch (per folder)")
@option('-n', '--dry-run', is_flag=True, help="Show what would be fetched")
@option('-p', '--password', help="IMAP password (overrides account)")
@option('-R', '--reconnect-min', default=100, help="Min msgs after reconnect before allowing another (0=disable)")
@option('-r', '--retry', is_flag=True, help="Retry previously failed UIDs only")
@tag_option
@option('-T', '--cache-ttl', type=int, default=60, help="UID cache TTL in minutes (default 60, 0 = always refresh)")
@option('-u', '--user', help="IMAP username (overrides account)")
@option('-v', '--verbose', is_flag=True, help="Show each message")
@argument('account')
def pull(
    cache_ttl: int,
    checkpoint_interval: int,
    max_errors: int,
    folder: tuple[str, ...],
    full: bool,
    limit: int | None,
    dry_run: bool,
    password: str | None,
    reconnect_min: int,
    retry: bool,
    tag: str | None,
    user: str | None,
    verbose: bool,
    account: str,
):
    """Pull emails from IMAP to local storage.

    By default, pulls from all folders. Use -f to pull specific folder(s).

    \b
    Examples:
      eml pull gmail                      # Pull all folders
      eml pull gmail -f INBOX -f Sent     # Pull INBOX and Sent
      eml pull y/user -f INBOX -l 100     # Pull first 100 from INBOX
      eml pull gmail -n                   # Dry run
    """
    # Look up account
    acct = get_account_any(account)
    if not acct:
        err(f"Account '{account}' not found.")
        err("Available accounts: eml accounts")
        err("Add an account: eml account add <name> <type> <user> -p <password>")
        err("Example: eml account add y yahoo user@yahoo.com -p 'app-password'")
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
        client.connect(src_user, src_password)

        if has_cfg:
            layout = get_storage_layout(root) if not dry_run else None
            if not dry_run:
                eml_dir = root / ".eml"
                file_index = FileIndex(eml_dir)
                file_index.connect()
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
            folders_to_pull = []
            for flags, _, name, count in client.list_folders():
                if "\\Noselect" not in flags:
                    folders_to_pull.append(name)
            echo(f"Found {len(folders_to_pull)} folders to sync")

        # Track totals across all folders
        total_fetched = 0
        total_skipped = 0
        total_failed = 0
        any_aborted = False

        # Pull from each folder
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
            )

            total_fetched += fetched
            total_skipped += skipped
            total_failed += failed
            if aborted:
                any_aborted = True
                # Continue to next folder even if one aborts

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
