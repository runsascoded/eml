"""IMAP client wrappers for Gmail and Zoho."""

import imaplib
import email
import re
from email.policy import default as email_policy
from email.utils import parsedate_to_datetime
from dataclasses import dataclass, field
from datetime import datetime
from typing import Iterator


GMAIL_IMAP_HOST = "imap.gmail.com"
GMAIL_IMAP_PORT = 993
ZOHO_IMAP_HOST = "imap.zoho.com"
ZOHO_IMAP_PORT = 993


def quote_folder(folder: str) -> str:
    """Quote folder name for IMAP if it contains special characters."""
    if ' ' in folder or '"' in folder or '\\' in folder:
        escaped = folder.replace('\\', '\\\\').replace('"', '\\"')
        return f'"{escaped}"'
    return folder


@dataclass
class EmailInfo:
    """Lightweight email metadata for listing/filtering."""
    uid: bytes | int
    message_id: str
    date: datetime | None
    from_addr: str
    to_addr: str
    cc_addr: str
    subject: str
    in_reply_to: str = ""
    references: str = ""


@dataclass
class ServerMessage:
    """What a server says about a message, without its content."""
    uid: int
    flags: list[str]
    size: int
    message_id: str | None
    date: datetime | None


@dataclass
class FilterConfig:
    """Email filter configuration."""
    addresses: list[str] = field(default_factory=list)
    domains: list[str] = field(default_factory=list)
    from_addresses: list[str] = field(default_factory=list)
    from_domains: list[str] = field(default_factory=list)

    def is_empty(self) -> bool:
        return (
            not self.addresses
            and not self.domains
            and not self.from_addresses
            and not self.from_domains
        )

    def build_imap_query(self) -> str:
        """Build IMAP search query from filters.

        addresses/domains match To/From/Cc; from_* only match From.
        """
        terms: list[str] = []

        for addr in self.addresses:
            terms.append(f'TO "{addr}"')
            terms.append(f'FROM "{addr}"')
            terms.append(f'CC "{addr}"')

        for domain in self.domains:
            terms.append(f'TO "{domain}"')
            terms.append(f'FROM "{domain}"')
            terms.append(f'CC "{domain}"')

        for addr in self.from_addresses:
            terms.append(f'FROM "{addr}"')

        for domain in self.from_domains:
            terms.append(f'FROM "{domain}"')

        if not terms:
            return "ALL"

        if len(terms) == 1:
            return f"({terms[0]})"

        # Build nested OR: (OR (OR (OR a b) c) d)
        result = terms[0]
        for term in terms[1:]:
            result = f"OR {result} {term}"
        return f"({result})"


class IMAPClient:
    """Base IMAP client with common operations."""

    def __init__(self, host: str, port: int = 993):
        self.host = host
        self.port = port
        self._conn: imaplib.IMAP4_SSL | None = None
        self._folder_names_cache: list[str] | None = None  # Cache for folder names

    def connect(self, user: str, password: str) -> None:
        self._conn = imaplib.IMAP4_SSL(self.host, self.port)
        self._conn.login(user, password)
        self._folder_names_cache = None  # Clear cache on new connection

    def disconnect(self) -> None:
        if self._conn:
            try:
                self._conn.logout()
            except Exception:
                pass
            self._conn = None

    def reconnect(self, user: str, password: str) -> None:
        """Disconnect and reconnect. Useful when connection becomes stale."""
        self.disconnect()
        self.connect(user, password)

    def _quote_folder(self, folder: str) -> str:
        """Quote folder name if it contains spaces or special chars."""
        if ' ' in folder or any(c in folder for c in '(){}[]"\\'):
            # Escape any existing quotes and wrap in quotes
            return '"' + folder.replace('\\', '\\\\').replace('"', '\\"') + '"'
        return folder

    def get_folder_status(self, folder: str) -> int | None:
        """Get message count for a folder using STATUS (faster than SELECT)."""
        quoted = self._quote_folder(folder)
        typ, data = self.conn.status(quoted, "(MESSAGES)")
        if typ != "OK":
            return None
        # Parse response like: b'"folder name" (MESSAGES 42)'
        if data and data[0]:
            decoded = data[0].decode() if isinstance(data[0], bytes) else data[0]
            match = re.search(r'MESSAGES\s+(\d+)', decoded)
            if match:
                return int(match.group(1))
        return None

    def get_folder_names(self, use_cache: bool = True) -> list[str]:
        """Get list of folder names (cached after first fetch)."""
        if use_cache and self._folder_names_cache is not None:
            return self._folder_names_cache

        typ, data = self.conn.list()
        if typ != "OK":
            return []

        names = []
        for item in data:
            if item is None:
                continue
            decoded = item.decode() if isinstance(item, bytes) else item
            match = re.match(r'\(([^)]*)\)\s+"([^"]+)"\s+"?([^"]+)"?', decoded)
            if match:
                names.append(match.group(3))

        self._folder_names_cache = names
        return names

    def normalize_folder_name(self, folder: str) -> str:
        """Get the canonical folder name from server (case-insensitive match).

        Returns the server's version of the folder name if found,
        otherwise returns the original.
        """
        folder_lower = folder.lower()
        for name in self.get_folder_names():
            if name.lower() == folder_lower:
                return name
        return folder

    def list_folders(self) -> list[tuple[str, str, str, int | None]]:
        """List all folders. Returns [(flags, delimiter, name, count), ...]."""
        import sys

        typ, data = self.conn.list()
        if typ != "OK":
            raise RuntimeError(f"Failed to list folders: {data}")

        folders = []
        for item in data:
            if item is None:
                continue
            # Parse: b'(\\HasNoChildren) "/" "INBOX"'
            decoded = item.decode() if isinstance(item, bytes) else item
            # Extract flags, delimiter, and name
            match = re.match(r'\(([^)]*)\)\s+"([^"]+)"\s+"?([^"]+)"?', decoded)
            if match:
                flags, delim, name = match.groups()
                # Skip STATUS for folders that can't be selected
                if "\\Noselect" in flags:
                    count = None
                else:
                    # Get message count using STATUS (faster than SELECT)
                    try:
                        count = self.get_folder_status(name)
                    except Exception as e:
                        print(f"Warning: couldn't get count for '{name}': {e}", file=sys.stderr)
                        count = None
                folders.append((flags, delim, name, count))
        return folders

    @property
    def conn(self) -> imaplib.IMAP4_SSL:
        if not self._conn:
            raise RuntimeError("Not connected")
        return self._conn

    def create_folder(self, folder: str) -> None:
        """Create a folder if it doesn't exist."""
        if folder not in self.get_folder_names():
            typ, data = self.conn.create(quote_folder(folder))
            if typ != "OK" and b"ALREADYEXISTS" not in data[0]:
                raise RuntimeError(f"Failed to create folder {folder}: {data}")
            self._folder_names_cache = None

    def select_folder(self, folder: str, readonly: bool = True) -> tuple[int, int]:
        """Select a folder, return (message_count, uidvalidity)."""
        quoted = self._quote_folder(folder)
        typ, data = self.conn.select(quoted, readonly=readonly)
        if typ != "OK":
            raise RuntimeError(f"Failed to select folder {folder}: {data}")
        count = int(data[0])
        # Get UIDVALIDITY from response
        uidvalidity = self.conn.response("UIDVALIDITY")[1]
        if uidvalidity and uidvalidity[0]:
            uidvalidity = int(uidvalidity[0])
        else:
            uidvalidity = 0
        return count, uidvalidity

    def search(self, criteria: str) -> list[bytes]:
        """Search for messages matching criteria, return UIDs."""
        typ, data = self.conn.uid("SEARCH", None, criteria)
        if typ != "OK":
            raise RuntimeError(f"Search failed: {data}")
        return data[0].split()

    def search_uids_after(self, last_uid: int) -> list[bytes]:
        """Search for UIDs greater than last_uid (for incremental sync)."""
        # IMAP UID search: UID <n>:* returns UIDs >= n
        # We want > last_uid, so use last_uid+1:*
        criteria = f"UID {last_uid + 1}:*"
        return self.search(criteria)

    def get_folder_size(self) -> int:
        """Get total size of all messages in currently selected folder."""
        typ, data = self.conn.fetch("1:*", "(RFC822.SIZE)")
        if typ != "OK":
            return 0
        total = 0
        for item in data:
            if item and isinstance(item, tuple):
                # Parse: b'1 (RFC822.SIZE 12345)'
                match = re.search(rb'RFC822\.SIZE\s+(\d+)', item[0])
                if match:
                    total += int(match.group(1))
            elif item and isinstance(item, bytes):
                match = re.search(rb'RFC822\.SIZE\s+(\d+)', item)
                if match:
                    total += int(match.group(1))
        return total

    def fetch_info(self, uid: bytes | int) -> EmailInfo:
        """Fetch lightweight email info (headers only)."""
        # Ensure UID is bytes for imaplib
        uid_bytes = uid if isinstance(uid, bytes) else str(uid).encode()
        typ, data = self.conn.uid(
            "FETCH", uid_bytes, "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID DATE FROM TO CC SUBJECT IN-REPLY-TO REFERENCES)])"
        )
        if typ != "OK" or not data or not data[0]:
            raise RuntimeError(f"Failed to fetch headers for UID {uid}")

        # Handle unexpected response format
        if not isinstance(data[0], tuple) or len(data[0]) < 2:
            raise RuntimeError(f"Unexpected FETCH response format for UID {uid}: {data[0]!r}")

        header_data = data[0][1]
        if isinstance(header_data, int):
            raise RuntimeError(f"Got integer instead of bytes for UID {uid}: {header_data}")
        msg = email.message_from_bytes(header_data, policy=email_policy)

        date = None
        if msg["Date"]:
            try:
                date = parsedate_to_datetime(msg["Date"])
            except Exception:
                pass

        return EmailInfo(
            uid=uid,
            message_id=msg.get("Message-ID", ""),
            date=date,
            from_addr=msg.get("From", ""),
            to_addr=msg.get("To", ""),
            cc_addr=msg.get("Cc", ""),
            subject=msg.get("Subject", ""),
            in_reply_to=msg.get("In-Reply-To", ""),
            references=msg.get("References", ""),
        )

    def fetch_state(self, uids: list[bytes | int], batch_size: int = 5000) -> dict[int, tuple[list[str], str]]:
        """Flags and `INTERNALDATE` (e.g. `17-Jul-1996 02:44:25 -0700`) of messages in the selected folder, by UID."""
        state = {}
        ordered = sorted(int(uid) for uid in uids)
        for i in range(0, len(ordered), batch_size):
            batch = ordered[i:i + batch_size]
            typ, data = self.conn.uid("FETCH", f"{batch[0]}:{batch[-1]}", "(FLAGS INTERNALDATE)")
            if typ != "OK":
                raise RuntimeError(f"Failed to fetch flags: {data}")
            for item in data:
                if item is None:
                    continue
                uid, flags, date = (
                    re.search(pattern, item)
                    for pattern in (rb"UID (\d+)", rb"FLAGS \(([^)]*)\)", rb'INTERNALDATE "([^"]+)"')
                )
                if uid and flags and date:  # else an unsolicited update, not an answer to this FETCH
                    state[int(uid[1])] = (flags[1].decode().split(), date[1].decode().strip())
        return state

    def fetch_overview(self, uids: list[bytes | int], batch_size: int = 1000) -> list[ServerMessage]:
        """Flags, size, Message-ID and date of messages in the selected folder."""
        out = []
        ordered = sorted(int(uid) for uid in uids)
        for i in range(0, len(ordered), batch_size):
            uid_set = ",".join(map(str, ordered[i:i + batch_size]))
            typ, data = self.conn.uid("FETCH", uid_set, "(FLAGS RFC822.SIZE BODY.PEEK[HEADER.FIELDS (MESSAGE-ID DATE)])")
            if typ != "OK":
                raise RuntimeError(f"Failed to fetch message overviews: {data}")
            for item, after in zip(data, [*data[1:], None]):
                if not isinstance(item, tuple):
                    continue
                attrs = item[0] + (after if isinstance(after, bytes) else b"")  # attributes may follow the header literal
                headers = email.message_from_bytes(item[1])
                try:
                    date = parsedate_to_datetime(headers["Date"]) if headers["Date"] else None
                except ValueError:
                    date = None
                out.append(ServerMessage(
                    uid=int(re.search(rb"UID (\d+)", attrs)[1]),
                    flags=re.search(rb"FLAGS \(([^)]*)\)", attrs)[1].decode().split(),
                    size=int(re.search(rb"RFC822\.SIZE (\d+)", attrs)[1]),
                    message_id=str(headers["Message-ID"] or "").strip() or None,
                    date=date,
                ))
        return out

    def fetch_header_fields(self, uids: list[bytes | int], fields: list[str], batch_size: int = 1000) -> dict[int, bytes]:
        """These header fields (raw, as the server has them) of messages in the selected folder, by UID."""
        out = {}
        ordered = sorted(int(uid) for uid in uids)
        for i in range(0, len(ordered), batch_size):
            uid_set = ",".join(map(str, ordered[i:i + batch_size]))
            typ, data = self.conn.uid("FETCH", uid_set, f"(BODY.PEEK[HEADER.FIELDS ({' '.join(fields)})])")
            if typ != "OK":
                raise RuntimeError(f"Failed to fetch header fields: {data}")
            for item, after in zip(data, [*data[1:], None]):
                if isinstance(item, tuple):
                    attrs = item[0] + (after if isinstance(after, bytes) else b"")  # UID may follow the literal
                    out[int(re.search(rb"UID (\d+)", attrs)[1])] = item[1]
        return out

    def add_flag(self, uids: list[int], flag: str, batch_size: int = 1000) -> None:
        """Set a flag on messages in the selected folder (selected with `readonly=False`)."""
        for i in range(0, len(uids), batch_size):
            typ, data = self.conn.uid("STORE", ",".join(map(str, uids[i:i + batch_size])), "+FLAGS.SILENT", f"({flag})")
            if typ != "OK":
                raise RuntimeError(f"Failed to set {flag}: {data}")

    def fetch_message_ids_batch(self, uids: list[bytes | int], batch_size: int = 500) -> dict[int, str]:
        """Batch fetch Message-IDs for multiple UIDs.

        Returns dict mapping UID (int) -> Message-ID (str).
        Much faster than individual fetch_info() calls.
        """
        result = {}
        # Convert all UIDs to int for consistent keys
        uid_list = [int(u) if isinstance(u, bytes) else u for u in uids]

        for i in range(0, len(uid_list), batch_size):
            batch = uid_list[i:i + batch_size]
            # IMAP UID FETCH accepts comma-separated UIDs
            uid_set = ",".join(str(u) for u in batch)
            typ, data = self.conn.uid(
                "FETCH", uid_set, "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID)])"
            )
            if typ != "OK":
                continue

            # Parse response - each message gets a tuple (metadata, headers)
            for item in data:
                if not isinstance(item, tuple) or len(item) < 2:
                    continue
                # First element is like b'7763 (UID 1299856 BODY[HEADER.FIELDS (MESSAGE-ID)] {42}'
                meta = item[0]
                if isinstance(meta, bytes):
                    # Extract UID from response (look for "UID <number>")
                    uid_match = re.search(rb"UID (\d+)", meta)
                    if uid_match:
                        uid_int = int(uid_match.group(1))
                        # Parse headers
                        header_data = item[1]
                        if isinstance(header_data, bytes):
                            msg = email.message_from_bytes(header_data, policy=email_policy)
                            msg_id = msg.get("Message-ID", "")
                            if msg_id:
                                result[uid_int] = msg_id

        return result

    def fetch_raw(self, uid: bytes | int) -> bytes:
        """Fetch full raw message by UID."""
        # Ensure UID is bytes for imaplib
        uid_bytes = uid if isinstance(uid, bytes) else str(uid).encode()
        typ, data = self.conn.uid("FETCH", uid_bytes, "(RFC822)")
        if typ != "OK" or not data or not data[0]:
            raise RuntimeError(f"Failed to fetch message for UID {uid}")

        # Handle unexpected response format
        if not isinstance(data[0], tuple) or len(data[0]) < 2:
            raise RuntimeError(f"Unexpected FETCH response format for UID {uid}: {data[0]!r}")

        raw_data = data[0][1]
        if isinstance(raw_data, int):
            raise RuntimeError(f"Got integer instead of bytes for UID {uid}: {raw_data}")

        return raw_data

    def get_message_ids(self, folder: str) -> set[str]:
        """Get all Message-IDs in a folder (for deduplication)."""
        self.select_folder(folder, readonly=True)  # ignore uidvalidity here
        uids = self.search("ALL")
        message_ids = set()
        for uid in uids:
            try:
                info = self.fetch_info(uid)
                if info.message_id:
                    message_ids.add(info.message_id)
            except Exception:
                continue
        return message_ids

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.disconnect()


class GmailClient(IMAPClient):
    """Gmail-specific IMAP client."""

    def __init__(self):
        super().__init__(GMAIL_IMAP_HOST, GMAIL_IMAP_PORT)
        self.all_mail_folder = "[Gmail]/All Mail"

    def search_by_filters(self, filters: FilterConfig) -> list[bytes]:
        """Search for emails matching filter config."""
        self.select_folder(self.all_mail_folder, readonly=True)  # ignore uidvalidity
        query = filters.build_imap_query()
        return self.search(query)

    def iter_messages(
        self,
        filters: FilterConfig,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> Iterator[EmailInfo]:
        """Iterate over messages matching filters."""
        uids = self.search_by_filters(filters)
        for uid in uids:
            try:
                info = self.fetch_info(uid)
                if start_date and info.date and info.date < start_date:
                    continue
                if end_date and info.date and info.date > end_date:
                    continue
                yield info
            except Exception:
                continue


class ZohoClient(IMAPClient):
    """Zoho-specific IMAP client."""

    def __init__(self):
        super().__init__(ZOHO_IMAP_HOST, ZOHO_IMAP_PORT)

    def append_message(
        self,
        folder: str,
        raw_message: bytes,
        date: datetime | None = None,
    ) -> bool:
        """Append a message to a folder, preserving original date."""
        flags = None
        if date:
            internal_date = imaplib.Time2Internaldate(date.timetuple())
        else:
            internal_date = None

        typ, data = self.conn.append(folder, flags, internal_date, raw_message)
        return typ == "OK"
