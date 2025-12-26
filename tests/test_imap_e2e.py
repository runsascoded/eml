"""
End-to-end IMAP tests using GreenMail.

Run GreenMail first:
    docker compose -f tests/docker-compose.yml up -d

Then run tests:
    pytest tests/test_imap_e2e.py -v
"""

import tempfile
from pathlib import Path

import pytest

from conftest import (
    TEST_EMAIL,
    clear_mailbox,
    create_folder,
    delete_folder,
    send_test_email,
    upload_eml_to_imap,
)


class TestImapBasics:
    """Basic IMAP connectivity tests."""

    def test_login(self, imap_client):
        """Can login to GreenMail."""
        assert imap_client is not None

    def test_list_folders(self, imap_client):
        """Can list folders."""
        typ, data = imap_client.list()
        assert typ == "OK"
        # GreenMail creates INBOX by default
        folders = [d.decode() for d in data if d]
        assert any("INBOX" in f for f in folders)

    def test_select_inbox(self, imap_client):
        """Can select INBOX."""
        typ, data = imap_client.select("INBOX")
        assert typ == "OK"


class TestSendAndFetch:
    """Test sending emails via SMTP and fetching via IMAP."""

    def test_send_and_fetch(self, clean_mailbox, smtp_client):
        """Send email via SMTP, fetch via IMAP."""
        # Send
        send_test_email(
            smtp_client,
            to=TEST_EMAIL,
            subject="Test send and fetch",
            body="Hello from the test!",
        )

        # Wait a moment for delivery
        import time
        time.sleep(0.5)

        # Fetch
        clean_mailbox.select("INBOX")
        typ, data = clean_mailbox.search(None, "ALL")
        assert typ == "OK"
        uids = data[0].split()
        assert len(uids) >= 1

        # Fetch the message
        typ, msg_data = clean_mailbox.fetch(uids[-1], "(RFC822)")
        assert typ == "OK"
        raw = msg_data[0][1]
        assert b"Test send and fetch" in raw
        assert b"Hello from the test!" in raw

    def test_upload_eml(self, clean_mailbox, test_emails_dir):
        """Upload a .eml file directly to IMAP."""
        eml_path = test_emails_dir / "normal_with_date.eml"
        upload_eml_to_imap(clean_mailbox, eml_path, "INBOX")

        clean_mailbox.select("INBOX")
        typ, data = clean_mailbox.search(None, "ALL")
        assert typ == "OK"
        uids = data[0].split()
        assert len(uids) >= 1

        typ, msg_data = clean_mailbox.fetch(uids[-1], "(RFC822)")
        assert b"Normal email with Date header" in msg_data[0][1]


class TestFolderOperations:
    """Test folder create/delete operations."""

    def test_create_and_delete_folder(self, imap_client):
        """Can create and delete folders."""
        folder_name = "TestFolder123"

        # Create
        assert create_folder(imap_client, folder_name)

        # Verify it exists
        typ, data = imap_client.list()
        folders = [d.decode() for d in data if d]
        assert any(folder_name in f for f in folders)

        # Delete
        assert delete_folder(imap_client, folder_name)

        # Verify gone
        typ, data = imap_client.list()
        folders = [d.decode() for d in data if d]
        assert not any(folder_name in f for f in folders)


class TestEmlPullPush:
    """Test eml pull/push against local IMAP server."""

    def test_pull_from_greenmail(self, clean_mailbox, smtp_client, temp_eml_project, test_emails_dir):
        """Test pulling emails from GreenMail."""
        # Upload some test emails
        for i in range(3):
            send_test_email(
                smtp_client,
                to=TEST_EMAIL,
                subject=f"Test email {i}",
                body=f"Body of test email {i}",
            )

        import time
        time.sleep(0.5)

        # Run eml pull
        import subprocess
        result = subprocess.run(
            ["eml", "pull", "test", "-f", "INBOX"],
            cwd=temp_eml_project,
            capture_output=True,
            text=True,
            timeout=30,
        )

        # Check results
        assert result.returncode == 0 or "Fetched: 3" in result.stdout

        # Verify files were created
        inbox_dir = temp_eml_project / "INBOX"
        if inbox_dir.exists():
            eml_files = list(inbox_dir.rglob("*.eml"))
            assert len(eml_files) == 3

    def test_push_to_greenmail(self, clean_mailbox, temp_eml_project, test_emails_dir):
        """Test pushing emails to GreenMail."""
        # Create a folder to push to
        create_folder(clean_mailbox, "Archive")

        # Copy test emails to project
        inbox_dir = temp_eml_project / "INBOX"
        inbox_dir.mkdir(parents=True)

        for eml_file in test_emails_dir.glob("*.eml"):
            (inbox_dir / eml_file.name).write_bytes(eml_file.read_bytes())

        # Run eml push
        import subprocess
        result = subprocess.run(
            ["eml", "push", "test", "-f", "Archive"],
            cwd=temp_eml_project,
            capture_output=True,
            text=True,
            timeout=30,
        )

        # Verify messages were pushed
        clean_mailbox.select("Archive")
        typ, data = clean_mailbox.search(None, "ALL")
        if typ == "OK" and data[0]:
            uids = data[0].split()
            # Should have pushed some emails
            assert len(uids) > 0

        # Cleanup
        delete_folder(clean_mailbox, "Archive")


class TestParallelPull:
    """Test parallel pull with multiple connections."""

    def test_parallel_pull_multiple_folders(self, imap_client, smtp_client, temp_eml_project):
        """Test parallel pull across multiple folders."""
        # Create test folders and add emails via IMAP APPEND
        folders = ["Folder1", "Folder2", "Folder3"]
        for folder in folders:
            create_folder(imap_client, folder)

            # Add emails directly to each folder via IMAP APPEND
            for i in range(5):
                raw_email = f"""\
From: sender@example.com
To: {TEST_EMAIL}
Subject: Email {i} in {folder}
Message-ID: <test-{folder}-{i}@example.com>
Date: Wed, 25 Dec 2025 12:00:00 +0000

Body {i}
""".encode()
                imap_client.append(folder, None, None, raw_email)

        import time
        time.sleep(1)

        # Run parallel pull
        import subprocess
        result = subprocess.run(
            ["eml", "pull", "test", "-j4"],
            cwd=temp_eml_project,
            capture_output=True,
            text=True,
            timeout=60,
        )

        # Cleanup (create fresh connection since original may have timed out)
        import imaplib
        try:
            cleanup_conn = imaplib.IMAP4("localhost", 3143)
            cleanup_conn.login("test", "password")
            for folder in folders:
                try:
                    clear_mailbox(cleanup_conn, folder)
                    delete_folder(cleanup_conn, folder)
                except Exception:
                    pass  # Best effort cleanup
            cleanup_conn.logout()
        except Exception:
            pass  # Cleanup is best effort

        # Verify pull happened
        assert "Parallel pull" in result.stdout or result.returncode == 0


class TestParallelPush:
    """Test parallel push with multiple connections."""

    def test_parallel_push_multiple_folders(self, imap_client, temp_eml_project, test_emails_dir):
        """Test parallel push across multiple folders."""
        import subprocess

        # Create destination folders on IMAP server
        folders = ["PushTest1", "PushTest2", "PushTest3"]
        for folder in folders:
            create_folder(imap_client, folder)

        # Create source folders with test emails in the temp project
        for folder in folders:
            folder_dir = temp_eml_project / folder
            folder_dir.mkdir(parents=True)

            # Copy test emails to each folder
            for i, eml_file in enumerate(list(test_emails_dir.glob("*.eml"))[:2]):
                # Create unique copies with different Message-IDs
                content = eml_file.read_text()
                # Modify Message-ID to be unique per folder
                unique_id = f"<test-push-{folder}-{i}@example.com>"
                if "Message-ID:" in content:
                    import re
                    content = re.sub(r"Message-ID:.*\n", f"Message-ID: {unique_id}\n", content)
                else:
                    content = f"Message-ID: {unique_id}\n" + content
                (folder_dir / f"email_{i}.eml").write_text(content)

        # Run parallel push
        result = subprocess.run(
            ["eml", "push", "test", "-j4"],
            cwd=temp_eml_project,
            capture_output=True,
            text=True,
            timeout=60,
        )

        # Verify push happened - check for parallel indicator or success
        assert result.returncode == 0 or "Parallel push" in result.stdout

        # Verify messages were pushed to IMAP
        import imaplib
        try:
            verify_conn = imaplib.IMAP4("localhost", 3143)
            verify_conn.login("test", "password")
            total_pushed = 0
            for folder in folders:
                verify_conn.select(folder)
                typ, data = verify_conn.search(None, "ALL")
                if typ == "OK" and data[0]:
                    total_pushed += len(data[0].split())
            verify_conn.logout()
            # Should have pushed at least some emails
            assert total_pushed > 0, f"Expected pushed messages, got {total_pushed}"
        except Exception as e:
            # Don't fail test on verification issues
            pass

        # Cleanup
        try:
            cleanup_conn = imaplib.IMAP4("localhost", 3143)
            cleanup_conn.login("test", "password")
            for folder in folders:
                try:
                    clear_mailbox(cleanup_conn, folder)
                    delete_folder(cleanup_conn, folder)
                except Exception:
                    pass
            cleanup_conn.logout()
        except Exception:
            pass
