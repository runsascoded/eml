"""V2 configuration and state management via YAML files."""

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .layouts.path_template import PRESETS, LEGACY_PRESETS, resolve_preset


def is_valid_layout(layout: str) -> bool:
    """Check if a layout string is valid (preset name or template)."""
    # Preset names
    if layout in PRESETS or layout in LEGACY_PRESETS:
        return True
    # "sqlite" is special
    if layout == "sqlite":
        return True
    # Otherwise must be a template (contain $)
    return "$" in layout

EML_DIR = ".eml"
CONFIG_FILE = "config.yaml"


@dataclass
class AccountConfig:
    """An IMAP account configuration."""
    name: str
    type: str  # "gmail", "zoho", "imap"
    user: str
    password: str
    host: str | None = None
    port: int = 993
    mode: str = "both"  # "pull", "push", or "both"


@dataclass
class EmlConfig:
    """Top-level eml project configuration."""
    layout: str = "default"  # Preset name or template string
    accounts: dict[str, AccountConfig] = field(default_factory=dict)


def find_eml_root(start: Path | None = None) -> Path | None:
    """Find eml project root (directory containing .eml/).

    First checks EML_ROOT environment variable, then walks up from start/cwd.
    """
    # Check EML_ROOT env var first
    env_root = os.environ.get("EML_ROOT")
    if env_root:
        env_path = Path(env_root).resolve()
        if (env_path / EML_DIR).is_dir():
            return env_path

    # Fall back to walking up from start/cwd
    path = (start or Path.cwd()).resolve()
    while path != path.parent:
        if (path / EML_DIR).is_dir():
            return path
        path = path.parent
    return None


def get_eml_root(require: bool = True) -> Path:
    """Get eml project root, raising if not found and require=True."""
    root = find_eml_root()
    if not root and require:
        raise FileNotFoundError(
            "Not in an eml project. Run 'eml init' first."
        )
    return root or Path.cwd()


def get_config_path(root: Path | None = None) -> Path:
    """Get path to config.yaml."""
    root = root or get_eml_root()
    return root / EML_DIR / CONFIG_FILE


def load_config(root: Path | None = None) -> EmlConfig:
    """Load config from config.yaml."""
    config_path = get_config_path(root)
    if not config_path.exists():
        return EmlConfig()

    with open(config_path) as f:
        data = yaml.safe_load(f) or {}

    accounts = {}
    for name, acct_data in data.get("accounts", {}).items():
        accounts[name] = AccountConfig(
            name=name,
            type=acct_data.get("type", "imap"),
            user=acct_data.get("user", ""),
            password=acct_data.get("password", ""),
            host=acct_data.get("host"),
            port=acct_data.get("port", 993),
            mode=acct_data.get("mode", "both"),
        )

    return EmlConfig(
        layout=data.get("layout", "default"),
        accounts=accounts,
    )


def save_config(config: EmlConfig, root: Path | None = None) -> None:
    """Save config to config.yaml."""
    config_path = get_config_path(root)
    config_path.parent.mkdir(parents=True, exist_ok=True)

    data = {"layout": config.layout}
    if config.accounts:
        data["accounts"] = {}
        for name, acct in config.accounts.items():
            acct_data = {
                "type": acct.type,
                "user": acct.user,
                "password": acct.password,
            }
            if acct.host:
                acct_data["host"] = acct.host
            if acct.port != 993:
                acct_data["port"] = acct.port
            if acct.mode != "both":
                acct_data["mode"] = acct.mode
            data["accounts"][name] = acct_data

    with open(config_path, "w") as f:
        yaml.dump(data, f, default_flow_style=False, sort_keys=False)


def get_account(name: str, root: Path | None = None) -> AccountConfig | None:
    """Get account by name from config."""
    config = load_config(root)
    return config.accounts.get(name)
