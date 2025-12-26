"""
IMAP e2e test fixtures using GreenMail.

Usage:
    1. Start GreenMail: docker compose -f tests/docker-compose.yml up -d
    2. Run tests: pytest tests/test_imap_e2e.py -v

GreenMail auto-creates users on first login, so no setup needed.
"""

import imaplib
import smtplib
import socket
import time
from email.message import EmailMessage
from pathlib import Path

import pytest


GREENMAIL_HOST = "localhost"
GREENMAIL_IMAP_PORT = 3143
GREENMAIL_SMTP_PORT = 3025

# Test credentials (GreenMail uses login without domain)
TEST_USER = "test"  # Full email is test@example.com but login is just "test"
TEST_EMAIL = "test@example.com"
TEST_PASSWORD = "password"


def is_greenmail_running() -> bool:
    """Check if GreenMail is accepting connections."""
    try:
        with socket.create_connection((GREENMAIL_HOST, GREENMAIL_IMAP_PORT), timeout=1):
            return True
    except (socket.error, socket.timeout):
        return False


def wait_for_greenmail(timeout: float = 10.0) -> bool:
    """Wait for GreenMail to be ready."""
    start = time.time()
    while time.time() - start < timeout:
        if is_greenmail_running():
            return True
        time.sleep(0.5)
    return False


@pytest.fixture(scope="session")
def greenmail_available():
    """Skip tests if GreenMail is not running."""
    if not is_greenmail_running():
        pytest.skip(
            "GreenMail not running. Start with: "
            "docker compose -f tests/docker-compose.yml up -d"
        )
    return True


@pytest.fixture
def imap_client(greenmail_available):
    """Provide an authenticated IMAP connection."""
    conn = imaplib.IMAP4(GREENMAIL_HOST, GREENMAIL_IMAP_PORT)
    conn.login(TEST_USER, TEST_PASSWORD)
    yield conn
    try:
        conn.logout()
    except Exception:
        pass


@pytest.fixture
def smtp_client(greenmail_available):
    """Provide an SMTP connection for sending test emails."""
    conn = smtplib.SMTP(GREENMAIL_HOST, GREENMAIL_SMTP_PORT)
    yield conn
    try:
        conn.quit()
    except Exception:
        pass


def send_test_email(
    smtp: smtplib.SMTP,
    to: str = TEST_EMAIL,
    subject: str = "Test email",
    body: str = "Test body",
    from_addr: str = "sender@example.com",
) -> str:
    """Send a test email and return Message-ID."""
    msg = EmailMessage()
    msg["From"] = from_addr
    msg["To"] = to
    msg["Subject"] = subject
    msg.set_content(body)

    smtp.send_message(msg)
    return msg["Message-ID"]


def upload_eml_to_imap(
    imap: imaplib.IMAP4,
    eml_path: Path,
    folder: str = "INBOX",
) -> None:
    """Upload a .eml file to IMAP folder."""
    raw = eml_path.read_bytes()
    imap.append(folder, None, None, raw)


def clear_mailbox(imap: imaplib.IMAP4, folder: str = "INBOX") -> int:
    """Delete all messages in a folder. Returns count deleted."""
    imap.select(folder)
    typ, data = imap.search(None, "ALL")
    if typ != "OK" or not data[0]:
        return 0

    uids = data[0].split()
    for uid in uids:
        imap.store(uid, "+FLAGS", "\\Deleted")
    imap.expunge()
    return len(uids)


def create_folder(imap: imaplib.IMAP4, folder: str) -> bool:
    """Create a folder if it doesn't exist."""
    typ, _ = imap.create(folder)
    return typ == "OK"


def delete_folder(imap: imaplib.IMAP4, folder: str) -> bool:
    """Delete a folder."""
    typ, _ = imap.delete(folder)
    return typ == "OK"


@pytest.fixture
def clean_mailbox(imap_client):
    """Provide an empty INBOX for testing."""
    clear_mailbox(imap_client, "INBOX")
    yield imap_client
    # Cleanup after test
    clear_mailbox(imap_client, "INBOX")


@pytest.fixture
def test_emails_dir():
    """Path to test .eml files."""
    return Path(__file__).parent.parent / "src" / "eml" / "test_data"


@pytest.fixture
def temp_eml_project(tmp_path, greenmail_available):
    """Create a temporary eml project directory configured for GreenMail."""
    project_dir = tmp_path / "eml_test"
    project_dir.mkdir()

    # Create .eml config
    # Use port 3993 (IMAPS) since eml only supports SSL connections
    eml_dir = project_dir / ".eml"
    eml_dir.mkdir()

    config_yaml = eml_dir / "config.yaml"
    config_yaml.write_text(f"""\
layout: default
accounts:
  test:
    type: imap
    host: {GREENMAIL_HOST}
    port: 3993
    user: {TEST_USER}
    password: {TEST_PASSWORD}
""")

    return project_dir
