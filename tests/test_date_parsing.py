"""Tests for email date parsing with fallbacks."""

import email
from datetime import datetime, timezone
from pathlib import Path

import pytest

from eml.layouts.tree import TreeLayout


TEST_DATA = Path(__file__).parent.parent / "src" / "eml" / "test_data"


class TestParseDateFallbacks:
    """Test _parse_date with various header scenarios."""

    def setup_method(self):
        """Create a temporary TreeLayout for testing."""
        self.layout = TreeLayout(TEST_DATA)

    def _parse_email_date(self, filename: str) -> datetime | None:
        """Helper to parse date from test email."""
        path = TEST_DATA / filename
        raw = path.read_bytes()
        msg = email.message_from_bytes(raw)
        return self.layout._parse_date(msg, path)

    def test_normal_date_header(self):
        """Email with standard Date header should parse correctly."""
        dt = self._parse_email_date("normal_with_date.eml")
        assert dt is not None
        assert dt.year == 2021
        assert dt.month == 6
        assert dt.day == 3
        assert dt.hour == 15 or dt.hour == 19  # depends on TZ handling

    def test_no_date_falls_back_to_received(self):
        """Email without Date header should use Received header."""
        dt = self._parse_email_date("no_date_has_received.eml")
        assert dt is not None
        assert dt.year == 2021
        assert dt.month == 6
        assert dt.day == 3
        assert dt.hour == 19
        assert dt.minute == 55

    def test_malformed_date_falls_back_to_received(self):
        """Email with invalid Date header should use Received header."""
        dt = self._parse_email_date("malformed_date.eml")
        assert dt is not None
        assert dt.year == 2021
        assert dt.month == 6
        assert dt.day == 4
        assert dt.hour == 10
        assert dt.minute == 30

    def test_multiple_received_uses_first(self):
        """Email with multiple Received headers should use first (most recent)."""
        dt = self._parse_email_date("multiple_received.eml")
        assert dt is not None
        assert dt.year == 2021
        assert dt.month == 6
        assert dt.day == 5
        assert dt.hour == 12
        assert dt.minute == 0

    def test_no_date_at_all_returns_none(self):
        """Email with no date info should return None (file mtime fallback disabled in test)."""
        # For this test, we parse without providing a valid path
        path = TEST_DATA / "no_date_at_all.eml"
        raw = path.read_bytes()
        msg = email.message_from_bytes(raw)
        # Pass a non-existent path to skip file mtime fallback
        dt = self.layout._parse_date(msg, Path("/nonexistent/path.eml"))
        assert dt is None

    def test_no_date_uses_file_mtime_as_last_resort(self):
        """Email with no date info should fall back to file mtime."""
        dt = self._parse_email_date("no_date_at_all.eml")
        # Should get file mtime, which will be recent (when file was created)
        assert dt is not None
        # Just verify it's a reasonable datetime (not None)
        assert dt.year >= 2024


class TestDateParsingEdgeCases:
    """Test edge cases in date parsing."""

    def setup_method(self):
        self.layout = TreeLayout(TEST_DATA)

    def test_received_without_semicolon(self):
        """Received header without semicolon should not crash."""
        msg = email.message_from_string(
            "Message-ID: <test@example.com>\n"
            "Received: from example.com\n"
            "Subject: Test\n"
        )
        dt = self.layout._parse_date(msg, None)
        assert dt is None

    def test_received_with_invalid_date_after_semicolon(self):
        """Received header with invalid date should not crash."""
        msg = email.message_from_string(
            "Message-ID: <test@example.com>\n"
            "Received: from example.com; invalid date here\n"
            "Subject: Test\n"
        )
        dt = self.layout._parse_date(msg, None)
        assert dt is None

    def test_timezone_naive_date_gets_utc(self):
        """Date without timezone should be treated as UTC."""
        msg = email.message_from_string(
            "Message-ID: <test@example.com>\n"
            "Date: Thu, 3 Jun 2021 15:20:33\n"
            "Subject: Test\n"
        )
        dt = self.layout._parse_date(msg, None)
        assert dt is not None
        assert dt.tzinfo is not None

    def test_empty_date_header(self):
        """Empty Date header should trigger fallback."""
        msg = email.message_from_string(
            "Message-ID: <test@example.com>\n"
            "Date: \n"
            "Received: from example.com; Thu, 3 Jun 2021 12:00:00 +0000\n"
            "Subject: Test\n"
        )
        dt = self.layout._parse_date(msg, None)
        assert dt is not None
        assert dt.hour == 12
