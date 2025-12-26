"""Account management commands."""

import sys

import click
from click import argument, echo, option

from ..config import AccountConfig, find_eml_root, load_config, save_config
from ..storage import ACCTS_DB, AccountStorage, GLOBAL_CONFIG_DIR, find_eml_dir

from .utils import AliasGroup, err, get_password, has_config


@click.group(cls=AliasGroup, aliases={
    'a': 'add',
    'h': 'host',
    'l': 'ls',
    'm': 'mode',
    'r': 'rename',
    'u': 'user',
})
def account():
    """Manage IMAP accounts."""
    pass


@account.command("add", no_args_is_help=True)
@option('-g', '--global', 'use_global', is_flag=True, help="Add to global config")
@option('-H', '--host', help="IMAP host (for generic imap type)")
@option('-p', '--password', 'password_opt', help="Password (prompts if not provided)")
@option('-P', '--port', type=int, default=993, help="IMAP port")
@option('-l', '--pull', 'pull_only', is_flag=True, help="Pull-only account")
@option('-s', '--push', 'push_only', is_flag=True, help="Push-only account")
@option('-t', '--type', 'acct_type', help="Account type (gmail, zoho, imap)")
@argument('name')
@argument('user')
def account_add(
    use_global: bool,
    host: str | None,
    password_opt: str | None,
    port: int,
    pull_only: bool,
    push_only: bool,
    acct_type: str | None,
    name: str,
    user: str,
):
    """Add or update an account.

    \b
    Examples:
      eml account add g/user gmail user@gmail.com
      eml account add y/user imap user@example.com --host imap.example.com
      eml account add g/src -l gmail src@gmail.com   # pull-only (source)
      eml account add y/dst -s imap dst@example.com  # push-only (dest)
      eml a a gmail user@gmail.com                   # using aliases
      echo "$PASS" | eml account add zoho user@example.com
      eml account add gmail user@gmail.com -g        # global account (V1 only)
    """
    if pull_only and push_only:
        err("Cannot use both --pull and --push")
        sys.exit(1)

    mode = "pull" if pull_only else ("push" if push_only else "both")
    password = get_password(password_opt)

    # Infer type from name if not specified
    if not acct_type:
        if "gmail" in name.lower():
            acct_type = "gmail"
        elif "zoho" in name.lower():
            acct_type = "zoho"
        else:
            err(f"Cannot infer account type from '{name}'. Use -t to specify.")
            sys.exit(1)

    # Global accounts always use V1 SQLite
    if use_global:
        accts_path = GLOBAL_CONFIG_DIR / ACCTS_DB
        GLOBAL_CONFIG_DIR.mkdir(parents=True, exist_ok=True)
        with AccountStorage(accts_path) as storage:
            storage.add(name, acct_type, user, password)
        echo(f"Account '{name}' saved ({acct_type}: {user}) [global]")
        return

    # Check for V2 project
    root = find_eml_root()
    if root and has_config(root):
        #  store in config.yaml
        config = load_config(root)
        config.accounts[name] = AccountConfig(
            name=name,
            type=acct_type,
            user=user,
            password=password,
            host=host,
            port=port,
            mode=mode,
        )
        save_config(config, root)
        mode_info = f" [{mode}-only]" if mode != "both" else ""
        echo(f"Account '{name}' saved ({acct_type}: {user}){mode_info} [config.yaml]")
    else:
        # Legacy:  store in accts.db
        eml_dir = find_eml_dir()
        if not eml_dir:
            err("Not in an eml project. Run 'eml init' first, or use -g for global.")
            sys.exit(1)
        with AccountStorage(eml_dir / ACCTS_DB) as storage:
            storage.add(name, acct_type, user, password)
        echo(f"Account '{name}' saved ({acct_type}: {user}) [local]")


@account.command("ls")
@option('-a', '--all', 'show_all', is_flag=True, help="Show both local and global accounts")
@option('-g', '--global', 'use_global', is_flag=True, help="Show global accounts only")
def account_ls(show_all: bool, use_global: bool):
    """List accounts.

    \b
    Examples:
      eml account ls        # local accounts (with global fallback info)
      eml a l               # using aliases
      eml account ls -g     # global accounts only
      eml account ls -a     # both local and global
    """
    accounts_found = False

    # V2 local accounts (config.yaml)
    root = find_eml_root()
    if not use_global and root and has_config(root):
        config = load_config(root)
        if config.accounts:
            accounts_found = True
            config_path = root / ".eml" / "config.yaml"
            echo(f"Accounts ({config_path}):\n")
            # Calculate column widths
            items = sorted(config.accounts.items())
            name_w = max(len(n) for n, _ in items)
            type_w = max(len(a.type) for _, a in items)
            has_modes = any(a.mode != "both" for _, a in items)
            has_hosts = any(a.host for _, a in items)
            for name, acct in items:
                parts = [f"  {name:<{name_w}}", f"{acct.type:<{type_w}}"]
                if has_modes:
                    parts.append(f"{acct.mode:<4}")
                parts.append(acct.user)
                if has_hosts and acct.host:
                    parts.append(f"({acct.host})")
                echo("  ".join(parts))
            echo()

    # V1 local accounts (accts.db)
    eml_dir = find_eml_dir()
    if not use_global and eml_dir and not has_config():
        local_accts_path = eml_dir / ACCTS_DB
        if local_accts_path.exists():
            with AccountStorage(local_accts_path) as storage:
                accounts = storage.list()
            if accounts:
                accounts_found = True
                echo(f"Local accounts ({local_accts_path}):\n")
                name_w = max(len(a.name) for a in accounts)
                type_w = max(len(a.type) for a in accounts)
                for acct in accounts:
                    echo(f"  {acct.name:<{name_w}}  {acct.type:<{type_w}}  {acct.user}")
                echo()

    # Global accounts (V1 SQLite)
    global_accts_path = GLOBAL_CONFIG_DIR / ACCTS_DB
    if (use_global or show_all or not accounts_found) and global_accts_path.exists():
        with AccountStorage(global_accts_path) as storage:
            accounts = storage.list()
        if accounts:
            accounts_found = True
            echo(f"Global accounts ({global_accts_path}):\n")
            name_w = max(len(a.name) for a in accounts)
            type_w = max(len(a.type) for a in accounts)
            for acct in accounts:
                echo(f"  {acct.name:<{name_w}}  {acct.type:<{type_w}}  {acct.user}")
            echo()

    if not accounts_found:
        echo("No accounts configured.")
        echo("  eml account add g/user gmail user@gmail.com")


@account.command("rm", no_args_is_help=True)
@option('-g', '--global', 'use_global', is_flag=True, help="Remove from global config")
@argument('name')
def account_rm(use_global: bool, name: str):
    """Remove an account.

    \b
    Examples:
      eml account rm gmail
      eml a r gmail           # using aliases
    """
    if use_global:
        accts_path = GLOBAL_CONFIG_DIR / ACCTS_DB
        if not accts_path.exists():
            err(f"No accounts database: {accts_path}")
            sys.exit(1)
        with AccountStorage(accts_path) as storage:
            removed = storage.remove(name)
        if removed:
            echo(f"Account '{name}' removed [global].")
        else:
            err(f"Account '{name}' not found.")
            sys.exit(1)
        return

    # Check for V2 project
    root = find_eml_root()
    if root and has_config(root):
        config = load_config(root)
        if name in config.accounts:
            del config.accounts[name]
            save_config(config, root)
            echo(f"Account '{name}' removed [config.yaml].")
        else:
            err(f"Account '{name}' not found.")
            sys.exit(1)
        return

    # Legacy:  remove from accts.db
    eml_dir = find_eml_dir()
    if not eml_dir:
        err("Not in an eml project. Run 'eml init' first, or use -g for global.")
        sys.exit(1)
    accts_path = eml_dir / ACCTS_DB
    if not accts_path.exists():
        err(f"No accounts database: {accts_path}")
        sys.exit(1)
    with AccountStorage(accts_path) as storage:
        removed = storage.remove(name)
    if removed:
        echo(f"Account '{name}' removed.")
    else:
        err(f"Account '{name}' not found.")
        sys.exit(1)


@account.command("rename", no_args_is_help=True)
@option('-g', '--global', 'use_global', is_flag=True, help="Rename in global config")
@argument('old_name')
@argument('new_name')
def account_rename(use_global: bool, old_name: str, new_name: str):
    """Rename an account.

    \b
    Examples:
      eml account rename gmail g/user
      eml a mv y/old y/new           # using aliases
    """
    if use_global:
        accts_path = GLOBAL_CONFIG_DIR / ACCTS_DB
        if not accts_path.exists():
            err(f"No accounts database: {accts_path}")
            sys.exit(1)
        with AccountStorage(accts_path) as storage:
            acct = storage.get(old_name)
            if not acct:
                err(f"Account '{old_name}' not found.")
                sys.exit(1)
            storage.remove(old_name)
            storage.add(new_name, acct.type, acct.user, acct.password)
        echo(f"Account renamed: '{old_name}' → '{new_name}' [global]")
        return

    # Check for V2 project
    root = find_eml_root()
    if root and has_config(root):
        config = load_config(root)
        if old_name not in config.accounts:
            err(f"Account '{old_name}' not found.")
            sys.exit(1)
        if new_name in config.accounts:
            err(f"Account '{new_name}' already exists.")
            sys.exit(1)
        # Rename by moving the entry
        config.accounts[new_name] = config.accounts.pop(old_name)
        config.accounts[new_name].name = new_name
        save_config(config, root)
        echo(f"Account renamed: '{old_name}' → '{new_name}' [config.yaml]")
        return

    # Legacy:  rename in accts.db
    eml_dir = find_eml_dir()
    if not eml_dir:
        err("Not in an eml project. Run 'eml init' first, or use -g for global.")
        sys.exit(1)
    accts_path = eml_dir / ACCTS_DB
    if not accts_path.exists():
        err(f"No accounts database: {accts_path}")
        sys.exit(1)
    with AccountStorage(accts_path) as storage:
        acct = storage.get(old_name)
        if not acct:
            err(f"Account '{old_name}' not found.")
            sys.exit(1)
        storage.remove(old_name)
        storage.add(new_name, acct.type, acct.user, acct.password)
    echo(f"Account renamed: '{old_name}' → '{new_name}'")


@account.command("mode", no_args_is_help=True)
@argument('name')
@argument('mode', type=click.Choice(['pull', 'push', 'both']), required=False)
def account_mode(name: str, mode: str | None):
    """Get or set the mode for an account.

    If MODE is provided, sets it. Otherwise shows current mode.

    \b
    Examples:
      eml account mode g/user             # Show current mode
      eml account mode g/user pull        # Set to pull-only
      eml account mode g/user push        # Set to push-only
      eml account mode g/user both        # Allow both operations
      eml a m g                           # Using aliases (show)
      eml a m g pull                      # Using aliases (set)
    """
    root = find_eml_root()
    if not root or not has_config(root):
        err("No eml project with config.yaml found.")
        sys.exit(1)

    config = load_config(root)
    if name not in config.accounts:
        err(f"Account '{name}' not found.")
        sys.exit(1)

    if mode:
        # Set mode
        config.accounts[name].mode = mode
        save_config(config, root)
        echo(f"Account '{name}' mode set to: {mode}")
    else:
        # Get mode
        echo(config.accounts[name].mode)


@account.command("host", no_args_is_help=True)
@option('-P', '--port', type=int, help="IMAP port (set alongside host)")
@argument('name')
@argument('host', required=False)
def account_host(name: str, host: str | None, port: int | None):
    """Get or set IMAP host for an account.

    If HOST is provided, sets it. Otherwise shows current host:port.

    \b
    Examples:
      eml account host g/user                       # Show host
      eml account host g/user imap.gmail.com        # Set host
      eml account host g/user imap.gmail.com -P 993 # Set host and port
      eml a h g                                     # Using aliases (show)
      eml a h g imap.example.com                    # Using aliases (set)
    """
    root = find_eml_root()

    # If setting, require V2 config
    if host or port:
        if not root or not has_config(root):
            err("No eml project with config.yaml found.")
            sys.exit(1)

        config = load_config(root)
        if name not in config.accounts:
            err(f"Account '{name}' not found.")
            sys.exit(1)

        acct = config.accounts[name]
        changes = []
        if host:
            acct.host = host
            changes.append(f"host={host}")
        if port:
            acct.port = port
            changes.append(f"port={port}")

        save_config(config, root)
        echo(f"Account '{name}' updated: {', '.join(changes)}")
        return

    # Get host
    if root and has_config(root):
        config = load_config(root)
        if name in config.accounts:
            acct = config.accounts[name]
            host_str = acct.host or f"imap.{acct.type}.com"
            port_str = f":{acct.port}" if acct.port != 993 else ""
            echo(f"{host_str}{port_str}")
            return

    # Check global
    global_accts_path = GLOBAL_CONFIG_DIR / ACCTS_DB
    if global_accts_path.exists():
        with AccountStorage(global_accts_path) as storage:
            acct = storage.get(name)
            if acct:
                echo(f"imap.{acct.type}.com")
                return

    err(f"Account '{name}' not found.")
    sys.exit(1)


@account.command("user", no_args_is_help=True)
@argument('name')
@argument('user', required=False)
def account_user(name: str, user: str | None):
    """Get or set username for an account.

    If USER is provided, sets it. Otherwise shows current username.

    \b
    Examples:
      eml account user g/user                  # Show username
      eml account user g/user new@gmail.com    # Set username
      eml a u g                                # Using aliases (show)
      eml a u g new@gmail.com                  # Using aliases (set)
    """
    root = find_eml_root()
    if not root or not has_config(root):
        err("No eml project with config.yaml found.")
        sys.exit(1)

    config = load_config(root)
    if name not in config.accounts:
        err(f"Account '{name}' not found.")
        sys.exit(1)

    if user:
        config.accounts[name].user = user
        save_config(config, root)
        echo(f"Account '{name}' user set to: {user}")
    else:
        echo(config.accounts[name].user)
