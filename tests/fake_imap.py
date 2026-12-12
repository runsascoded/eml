"""An in-memory IMAP account that stands in for `IMAPClient` in tests: `FakeServer` holds the folders, `client_class()` the connections."""
import email
import re
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime

from eml.imap import EmailInfo, ServerMessage


@dataclass
class FakeMessage:
    raw: bytes
    flags: set[str] = field(default_factory=set)
    internal_date: str | None = None


def matches(criteria: str, msg: email.message.Message) -> bool:
    """IMAP SEARCH, as far as tests use it: keys in sequence (AND), `( … )`, `OR a b`, `ALL`, and `TO`/`FROM`/`CC`/`SUBJECT "<text>"` (case-insensitive substring)."""
    tokens = re.findall(r'\(|\)|"[^"]*"|[^\s()]+', criteria)

    def key() -> bool:
        tok = tokens.pop(0)
        if tok == "(":
            result = True
            while tokens[0] != ")":
                result = key() and result
            tokens.pop(0)
            return result
        if tok == "OR":
            a, b = key(), key()
            return a or b
        if tok == "ALL":
            return True
        if tok in ("TO", "FROM", "CC", "SUBJECT"):
            return tokens.pop(0).strip('"').lower() in (msg[tok] or "").lower()
        raise ValueError(f"unsupported search key {tok!r} in {criteria!r}")

    result = True
    while tokens:
        result = key() and result
    return result


class FakeServer:
    """`folders[name][uid]` is a message. `fail_next(n)` makes the next `n` commands raise, as on a dropped connection.

    `search_limit` caps what a SEARCH other than `ALL` returns, as Yahoo's does (at 1,000).
    """

    def __init__(self, folders: dict[str, list[FakeMessage]] | None = None):
        self.folders = {name: dict(enumerate(msgs, 1)) for name, msgs in (folders or {}).items()}
        self.logins = 0
        self.failures = 0
        self.search_limit: int | None = None

    def fail_next(self, n: int):
        self.failures = n

    def command(self):
        if self.failures > 0:
            self.failures -= 1
            raise OSError("connection dropped")

    def contents(self) -> dict[str, list[tuple[bytes, list[str]]]]:
        return {name: [(m.raw, sorted(m.flags)) for m in msgs.values()] for name, msgs in self.folders.items()}

    def client_class(server):
        class FakeClient:
            def __init__(self, host: str = "imap.invalid", port: int = 993):
                self.host, self.port = host, port
                self._conn = None
                self.selected = None

            @property
            def conn(self):
                if self._conn is None:
                    raise RuntimeError("Not connected")
                return self._conn

            def connect(self, user: str, password: str):
                server.logins += 1
                self._conn = self

            def disconnect(self):
                self._conn = None

            def reconnect(self, user: str, password: str):
                self.disconnect()
                self.connect(user, password)

            def list_folders(self):
                return [("\\HasNoChildren", "/", name, len(msgs)) for name, msgs in server.folders.items()]

            def normalize_folder_name(self, folder: str) -> str:
                return next((f for f in server.folders if f.lower() == folder.lower()), folder)

            def create_folder(self, folder: str) -> bool:
                server.folders.setdefault(folder, {})
                return True

            def select_folder(self, folder: str, readonly: bool = True) -> tuple[int, int]:
                self.selected, self.readonly = server.folders[folder], readonly
                return len(self.selected), 1

            def search(self, criteria: str) -> list[bytes]:
                found = [str(uid).encode() for uid, m in self.selected.items() if matches(criteria, email.message_from_bytes(m.raw))]
                return found if criteria == "ALL" or server.search_limit is None else found[:server.search_limit]

            def fetch_header_fields(self, uids, fields: list[str]) -> dict[int, bytes]:
                out = {}
                for uid in map(int, uids):
                    h = email.message_from_bytes(self.selected[uid].raw)
                    out[uid] = "".join(f"{k}: {v}\r\n" for k, v in h.items() if k.lower() in {f.lower() for f in fields}).encode()
                return out

            def fetch_state(self, uids) -> dict[int, tuple[list[str], str | None]]:
                return {int(uid): (sorted(self.selected[int(uid)].flags), self.selected[int(uid)].internal_date) for uid in uids}

            def fetch_overview(self, uids) -> list[ServerMessage]:
                out = []
                for uid in map(int, uids):
                    m, h = self.selected[uid], email.message_from_bytes(self.selected[uid].raw)
                    out.append(ServerMessage(uid, sorted(m.flags), len(m.raw), h["Message-ID"], parsedate_to_datetime(h["Date"]) if h["Date"] else None))
                return out

            def add_flag(self, uids: list[int], flag: str):
                if self.readonly:
                    raise RuntimeError("folder is read-only")
                for uid in uids:
                    self.selected[uid].flags.add(flag)

            def fetch_info(self, uid) -> EmailInfo:
                server.command()
                msg = email.message_from_bytes(self.selected[int(uid)].raw)
                return EmailInfo(
                    uid=uid,
                    message_id=msg.get("Message-ID", ""),
                    date=parsedate_to_datetime(msg["Date"]) if msg["Date"] else None,
                    from_addr=msg.get("From", ""),
                    to_addr=msg.get("To", ""),
                    cc_addr=msg.get("Cc", ""),
                    subject=msg.get("Subject", ""),
                )

            def fetch_raw(self, uid) -> bytes:
                server.command()
                return self.selected[int(uid)].raw

            def append(self, folder: str, flags: str | None, internal_date: str | None, raw: bytes):
                server.command()
                msgs = server.folders[folder.strip('"')]
                msgs[max(msgs, default=0) + 1] = FakeMessage(raw, set((flags or "").strip("()").split()), internal_date)
                return "OK", [b"APPEND completed"]

        return FakeClient
