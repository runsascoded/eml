"""Previews: what a message itself says, apart from the history it quotes or forwards.

The twin of `eml.js`'s `previewText` / `ownText` / `forwardedText` and `bodyPreview`; `fixtures/text/preview.json` and
`fixtures/text/body-preview.json` hold the two equal. HTML is parsed with Lexbor (selectolax), an HTML5 parser like the
browser's `DOMParser`, so both sides see the same tree.
"""
import re

from selectolax.lexbor import LexborHTMLParser, LexborNode

HISTORY_RES = [
    re.compile(r"^\s*-{2,}\s*Forwarded message\s*-{2,}", re.I | re.M),  # Gmail, Superhuman
    re.compile(r"^\s*-{2,}\s*Original Message\s*-{2,}", re.I | re.M),  # Outlook (older), Yahoo
    re.compile(r"^\s*Begin forwarded message:", re.I | re.M),  # Apple Mail
    re.compile(r"^\s*On\s.{8,250}?\bwrote:", re.I | re.M | re.S),  # reply attribution (may wrap)
    re.compile(r"^\s*From:\s.{1,250}?\n\s*(Sent|Date):\s", re.I | re.M),  # Outlook reply/forward header
    re.compile(r"^\s*>", re.M),  # plain-text quoting
]
FORWARD_MARKER_RE = re.compile(r"^\s*(-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:)", re.I)
HEADER_LINE_RE = re.compile(r"^\s*(From|Date|Sent|Subject|To|Cc):", re.I)


def own_text(text: str) -> str:
    """The text before any quoted or forwarded history."""
    starts = [m.start() for r in HISTORY_RES if (m := r.search(text))]
    return text[: min(starts, default=len(text))]


def forwarded_text(text: str) -> str:
    """A forwarded message's header (marker line, then From/Date/Subject/To/Cc lines) → the forwarded text after it."""
    lines = text.split("\n")
    marker = next((i for i, line in enumerate(lines) if FORWARD_MARKER_RE.match(line)), None)
    if marker is None:
        return ""
    i = marker + 1
    while i < len(lines) and (HEADER_LINE_RE.match(lines[i]) or not lines[i].strip()):
        i += 1
    return "\n".join(lines[i:])


def squash(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip()


def preview_text(text: str, max_len: int = 200) -> str:
    """One-line preview: the message's own words; for a bare forward, the forwarded words."""
    return (squash(own_text(text)) or squash(own_text(forwarded_text(text))) or squash(text))[:max_len]


BLOCKS = "address, blockquote, div, dl, dt, dd, h1, h2, h3, h4, h5, h6, hr, li, ol, p, pre, section, table, tr, ul"
QUOTES = ".gmail_quote, blockquote[type='cite'], [id*='yahoo_quoted']"
FORWARD_RE = re.compile(r"-{2,}\s*Forwarded message\s*-{2,}|Begin forwarded message:", re.I)
FORWARD_HEAD_RE = re.compile(r"^\s*(-{2,}\s*Forwarded message|Begin forwarded message)", re.I)
OUTLOOK_DIVIDER_RE = re.compile(r"(divRplyFwdMsg|appendonsend)$")


def node_text(node: LexborNode) -> str:
    """A node's `textContent`: a comment's data, else its descendant text."""
    if node.is_comment_node:
        return node.comment_content or ""
    return node.text(deep=True) or ""


def attached(node: LexborNode) -> bool:
    """Whether `node` is still in its document (not inside a removed subtree)."""
    while node is not None:
        if node.tag == "-document":
            return True
        node = node.parent
    return False


def text_before(el: LexborNode, limit: int = 400) -> str:
    """Up to `limit` characters of text that precede `el` in its document."""
    out = ""
    node = el
    while node is not None and len(out) < limit:
        sib = node.prev
        while sib is not None and len(out) < limit:
            out = node_text(sib) + out
            sib = sib.prev
        node = node.parent
    return out[-limit:]


def is_forward(el: LexborNode) -> bool:
    """Whether quote markup `el` holds a forwarded message (the twin of `eml.js`'s `isForward`)."""
    before = text_before(el)
    if (m := FORWARD_RE.search(before)) and not re.search(r"\bwrote:", before[m.start():]):
        return True
    head = node_text(el)[:400]
    return bool(FORWARD_HEAD_RE.match(head)) or bool(
        OUTLOOK_DIVIDER_RE.search(el.attributes.get("id") or "") and re.search(r"Subject:\s*(FW|Fwd?):", head, re.I)
    )


def html_text(html: str, drop_quotes: bool) -> str:
    """HTML → text, one line per block or `<br>`, without styles, scripts or Gmail signatures; with `drop_quotes`, also
    without quoted history (forwards stay)."""
    tree = LexborHTMLParser(html)
    for node in tree.css("style, script, head, title, .gmail_signature"):
        node.remove()
    if drop_quotes:
        for node in tree.css(QUOTES):
            if attached(node) and not is_forward(node):
                node.remove()
    for br in tree.css("br"):
        br.replace_with("\n")
    for node in tree.css(BLOCKS):
        node.insert_before("\n")
        node.insert_after("\n")
    return tree.body.text(deep=True) if tree.body else ""


def body_preview(html: str | None, text: str | None, max_len: int = 200) -> str:
    """A body's own words on one line: quoted history and signatures dropped, forwards kept, then cut by `preview_text`'s
    rules for history that isn't marked up. A message that is all history keeps its full text."""
    if not html:
        return preview_text(text or "", max_len)
    return preview_text(html_text(html, True), max_len) or preview_text(html_text(html, False), max_len)
