"""Tests for pushed_ids tracking in SyncsDB."""

import tempfile
from pathlib import Path

import pytest

from eml.syncs import SyncsDB


class TestPushedIds:
    """Test pushed_ids table operations."""

    def setup_method(self):
        """Create temporary database for testing."""
        self.tmpdir = tempfile.mkdtemp()
        self.db_dir = Path(self.tmpdir)
        self.db = SyncsDB(self.db_dir)
        self.db.connect()

    def teardown_method(self):
        """Cleanup."""
        self.db.disconnect()

    def test_mark_and_check_pushed(self):
        """Test marking a message as pushed and checking it."""
        msg_id = "<test-123@example.com>"
        account = "g"
        folder = "INBOX"

        # Initially not pushed
        assert not self.db.is_pushed(msg_id, account, folder)
        assert not self.db.is_pushed(msg_id, account)

        # Mark as pushed
        self.db.mark_pushed(msg_id, account, folder)

        # Now should be pushed
        assert self.db.is_pushed(msg_id, account, folder)
        assert self.db.is_pushed(msg_id, account)  # Without folder filter

        # Different folder should not match with folder filter
        assert not self.db.is_pushed(msg_id, account, "Sent")

    def test_get_pushed_ids(self):
        """Test getting all pushed IDs for an account."""
        account = "g"
        folder = "INBOX"

        # Mark several messages
        for i in range(5):
            self.db.mark_pushed(f"<msg-{i}@example.com>", account, folder)

        # Get all pushed IDs
        pushed = self.db.get_pushed_ids(account)
        assert len(pushed) == 5
        assert "<msg-0@example.com>" in pushed
        assert "<msg-4@example.com>" in pushed

        # With folder filter
        pushed_inbox = self.db.get_pushed_ids(account, folder)
        assert len(pushed_inbox) == 5

        # Different folder should be empty
        pushed_sent = self.db.get_pushed_ids(account, "Sent")
        assert len(pushed_sent) == 0

    def test_count_pushed(self):
        """Test counting pushed messages."""
        account = "g"

        # Mark messages to different folders
        for i in range(3):
            self.db.mark_pushed(f"<inbox-{i}@example.com>", account, "INBOX")
        for i in range(2):
            self.db.mark_pushed(f"<sent-{i}@example.com>", account, "Sent")

        # Count all
        assert self.db.count_pushed(account) == 5

        # Count by folder
        assert self.db.count_pushed(account, "INBOX") == 3
        assert self.db.count_pushed(account, "Sent") == 2
        assert self.db.count_pushed(account, "Drafts") == 0

    def test_clear_pushed(self):
        """Test clearing pushed tracking."""
        account = "g"

        # Mark messages to different folders
        for i in range(3):
            self.db.mark_pushed(f"<inbox-{i}@example.com>", account, "INBOX")
        for i in range(2):
            self.db.mark_pushed(f"<sent-{i}@example.com>", account, "Sent")

        # Clear only INBOX
        deleted = self.db.clear_pushed(account, "INBOX")
        assert deleted == 3
        assert self.db.count_pushed(account) == 2  # Only Sent remains

        # Clear all for account
        deleted = self.db.clear_pushed(account)
        assert deleted == 2
        assert self.db.count_pushed(account) == 0

    def test_multiple_accounts(self):
        """Test pushed tracking across multiple accounts."""
        msg_id = "<shared-msg@example.com>"

        # Same message pushed to different accounts
        self.db.mark_pushed(msg_id, "gmail", "INBOX")
        self.db.mark_pushed(msg_id, "zoho", "INBOX")

        assert self.db.is_pushed(msg_id, "gmail")
        assert self.db.is_pushed(msg_id, "zoho")
        assert not self.db.is_pushed(msg_id, "yahoo")

        # Counts should be separate
        assert self.db.count_pushed("gmail") == 1
        assert self.db.count_pushed("zoho") == 1

    def test_idempotent_mark(self):
        """Test that marking same message twice is idempotent."""
        msg_id = "<test@example.com>"
        account = "g"
        folder = "INBOX"

        self.db.mark_pushed(msg_id, account, folder)
        self.db.mark_pushed(msg_id, account, folder)  # Should not error

        assert self.db.count_pushed(account) == 1


class TestMigratePushedTxt:
    """Test migration from pushed/*.txt files."""

    def setup_method(self):
        """Create temporary directory with legacy txt files."""
        self.tmpdir = tempfile.mkdtemp()
        self.root = Path(self.tmpdir)
        self.eml_dir = self.root / ".eml"
        self.eml_dir.mkdir()
        self.pushed_dir = self.eml_dir / "pushed"
        self.pushed_dir.mkdir()

        self.db = SyncsDB(self.eml_dir)
        self.db.connect()

    def teardown_method(self):
        self.db.disconnect()

    def test_migrate_single_file(self):
        """Test migrating a single pushed/*.txt file."""
        # Create legacy txt file
        txt_file = self.pushed_dir / "g.txt"
        txt_file.write_text(
            "<msg-1@example.com>\n"
            "<msg-2@example.com>\n"
            "<msg-3@example.com>\n"
        )

        # Run migration
        migrated = self.db.migrate_pushed_txt(self.root)

        assert migrated == {"g": 3}
        assert self.db.count_pushed("g") == 3
        assert self.db.is_pushed("<msg-1@example.com>", "g")
        assert self.db.is_pushed("<msg-2@example.com>", "g")
        assert self.db.is_pushed("<msg-3@example.com>", "g")

        # Original file should be renamed
        assert not txt_file.exists()
        assert (self.pushed_dir / "g.txt.migrated").exists()

    def test_migrate_multiple_files(self):
        """Test migrating multiple pushed/*.txt files."""
        # Create legacy txt files
        (self.pushed_dir / "gmail.txt").write_text("<gmail-1@example.com>\n")
        (self.pushed_dir / "zoho.txt").write_text(
            "<zoho-1@example.com>\n<zoho-2@example.com>\n"
        )

        migrated = self.db.migrate_pushed_txt(self.root)

        assert migrated == {"gmail": 1, "zoho": 2}
        assert self.db.count_pushed("gmail") == 1
        assert self.db.count_pushed("zoho") == 2

    def test_migrate_empty_file(self):
        """Test migrating empty pushed/*.txt file."""
        (self.pushed_dir / "empty.txt").write_text("")

        migrated = self.db.migrate_pushed_txt(self.root)

        assert migrated == {"empty": 0}

    def test_migrate_skips_already_migrated(self):
        """Test that migration skips .migrated files."""
        # Create already-migrated file
        (self.pushed_dir / "old.txt.migrated").write_text("<old@example.com>\n")

        migrated = self.db.migrate_pushed_txt(self.root)

        assert migrated == {}

    def test_migrate_no_pushed_dir(self):
        """Test migration when pushed/ dir doesn't exist."""
        self.pushed_dir.rmdir()

        migrated = self.db.migrate_pushed_txt(self.root)

        assert migrated == {}
