"""Rebuild uids.db command - reconstruct from server + local files."""

import sys

import click
from click import echo, option, style

from ..config import find_eml_root, load_config
from ..uids import get_uids_db

from .utils import err, has_config, require_init


@click.command("rebuild-uids")
@require_init
@option('-a', '--account', type=str, help="Specific account (default: all)")
@option('-f', '--folder', type=str, multiple=True, help="Folder(s) to rebuild (default: all)")
@option('-n', '--dry-run', is_flag=True, help="Show what would be rebuilt")
@option('-w', '--wipe', is_flag=True, help="Wipe existing data before rebuilding")
def rebuild_uids(
    account: str | None,
    folder: tuple[str, ...],
    dry_run: bool,
    wipe: bool,
):
    """Rebuild uids.db from server + local files.

    Reconstructs UID tracking by matching local files to server UIDs
    via Message-ID. Use this if uids.db was lost or corrupted.

    \b
    Examples:
      eml rebuild-uids                    # Rebuild all accounts/folders
      eml rebuild-uids -a y               # Rebuild just 'y' account
      eml rebuild-uids -w                 # Wipe and rebuild
      eml rebuild-uids -n                 # Dry run

    This is equivalent to running 'eml sync-uids' for each account,
    but handles multiple accounts automatically.
    """
    from .sync_uids import sync_uids

    root = find_eml_root()
    if not root or not has_config(root):
        err("No eml project found. Run 'eml init' first.")
        sys.exit(1)

    config = load_config(root)

    if wipe and not dry_run:
        uids_db_path = root / ".eml" / "uids.db"
        if uids_db_path.exists():
            echo(style("Wiping existing uids.db...", fg="yellow"))
            uids_db_path.unlink()
            # Also delete WAL and SHM files
            wal = uids_db_path.with_suffix(".db-wal")
            shm = uids_db_path.with_suffix(".db-shm")
            if wal.exists():
                wal.unlink()
            if shm.exists():
                shm.unlink()

    # Determine accounts
    if account:
        if account not in config.accounts:
            err(f"Account '{account}' not found.")
            err(f"Available: {', '.join(config.accounts.keys())}")
            sys.exit(1)
        accounts_to_sync = [account]
    else:
        accounts_to_sync = list(config.accounts.keys())

    if not accounts_to_sync:
        echo("No accounts configured. Run 'eml account add' first.")
        return

    echo(f"Rebuilding uids.db for {len(accounts_to_sync)} account(s)...")
    if dry_run:
        echo(style("DRY RUN - no changes will be made", fg="yellow"))
    echo()

    # Call sync_uids for each account via Click's context
    ctx = click.get_current_context()
    for acct_name in accounts_to_sync:
        echo(style(f"=== Account: {acct_name} ===", bold=True))

        # Build args for sync_uids
        args = [acct_name]
        if folder:
            for f in folder:
                args.extend(["-f", f])
        if dry_run:
            args.append("-n")

        try:
            ctx.invoke(sync_uids, account=acct_name, folder=folder, dry_run=dry_run)
        except SystemExit:
            # sync_uids may call sys.exit() on errors
            pass
        except Exception as e:
            err(f"Error syncing {acct_name}: {e}")

        echo()

    echo(style("Rebuild complete.", fg="green"))
