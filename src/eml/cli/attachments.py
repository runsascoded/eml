"""Attachment manipulation commands for .eml files."""

import email
import mimetypes
import re
import sys
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

import click
import humanize
from click import argument, echo, option

from .utils import AliasGroup, err


def get_attachments(msg: email.message.Message) -> list[dict]:
    """Get list of attachments from an email message.

    Returns list of dicts with keys: filename, content_type, size, part
    """
    attachments = []
    for part in msg.walk():
        content_disposition = part.get("Content-Disposition", "")
        if "attachment" in content_disposition or (
            part.get_content_maintype() not in ("text", "multipart")
            and part.get_filename()
        ):
            filename = part.get_filename() or "unnamed"
            payload = part.get_payload(decode=True)
            size = len(payload) if payload else 0
            attachments.append({
                "filename": filename,
                "content_type": part.get_content_type(),
                "size": size,
                "part": part,
            })
    return attachments


def compute_eml_output_path(
    original_path: Path,
    new_content: bytes,
    keep: bool = False,
) -> tuple[Path, bool]:
    """Compute output path for modified .eml file.

    If filename contains a SHA-like pattern (8+ hex chars), replace it with new SHA.
    Returns (output_path, should_delete_original).
    """
    import hashlib

    new_sha = hashlib.sha256(new_content).hexdigest()[:8]
    name = original_path.name

    # Pattern: 8+ consecutive hex characters (likely SHA)
    sha_pattern = re.compile(r'[0-9a-f]{8,}', re.IGNORECASE)
    match = sha_pattern.search(name)

    if match:
        # Replace SHA in filename
        old_sha = match.group()
        new_name = name[:match.start()] + new_sha + name[match.end():]
        new_path = original_path.parent / new_name

        if new_path == original_path:
            # SHA didn't change (unlikely but possible)
            return original_path, False
        elif keep:
            # Keep both files
            return new_path, False
        else:
            # Replace: write new, delete old
            return new_path, True
    else:
        # No SHA in filename
        if keep:
            # Generate a modified filename
            stem = original_path.stem
            suffix = original_path.suffix
            # Check for existing _v# suffix
            v_match = re.search(r'_v(\d+)$', stem)
            if v_match:
                num = int(v_match.group(1)) + 1
                new_stem = stem[:v_match.start()] + f"_v{num}"
            else:
                new_stem = stem + "_v2"
            return original_path.parent / (new_stem + suffix), False
        else:
            # Overwrite in place
            return original_path, False


def rebuild_message_with_attachments(
    original: email.message.Message,
    attachments: list[tuple[str, str, bytes]],
) -> email.message.Message:
    """Rebuild a message with new/modified attachments.

    attachments is a list of (filename, content_type, data) tuples.
    """
    # Create new multipart message
    new_msg = MIMEMultipart()

    # Copy headers (except content-type which will be set by MIMEMultipart)
    skip_headers = {"content-type", "content-transfer-encoding", "mime-version"}
    for key, value in original.items():
        if key.lower() not in skip_headers:
            new_msg[key] = value

    # Find and copy the text body from original
    body_added = False
    for part in original.walk():
        if part.get_content_maintype() == "text" and not body_added:
            content_disposition = part.get("Content-Disposition", "")
            if "attachment" not in content_disposition:
                text_part = MIMEText(
                    part.get_payload(decode=True).decode(
                        part.get_content_charset() or "utf-8", errors="replace"
                    ),
                    part.get_content_subtype(),
                    part.get_content_charset() or "utf-8",
                )
                new_msg.attach(text_part)
                body_added = True

    # Add attachments
    for filename, content_type, data in attachments:
        maintype, subtype = content_type.split("/", 1) if "/" in content_type else (content_type, "octet-stream")
        attachment = MIMEBase(maintype, subtype)
        attachment.set_payload(data)
        encoders.encode_base64(attachment)
        attachment.add_header(
            "Content-Disposition",
            "attachment",
            filename=filename,
        )
        new_msg.attach(attachment)

    return new_msg


@click.group(cls=AliasGroup, aliases={'a': 'add', 'l': 'list', 'ls': 'list', 'r': 'replace', 'rm': 'remove', 't': 'thumbnail', 'tn': 'thumbnail', 'x': 'extract'})
def attachments():
    """Manipulate attachments in .eml files."""
    pass


@attachments.command("list")
@argument("eml_path", type=click.Path(exists=True))
@option('-j', '--json', 'as_json', is_flag=True, help="Output as JSON")
def attachments_list(eml_path: str, as_json: bool):
    """List attachments in an .eml file."""
    import json as json_mod

    from ..config import get_eml_root
    from ..thumbnails import attachment_content_hash, get_thumbnail_path, is_supported_type

    path = Path(eml_path)
    with open(path, "rb") as f:
        msg = email.message_from_binary_file(f)

    atts = get_attachments(msg)

    # Try to get thumbnail info
    try:
        root = get_eml_root()
        eml_dir = root / ".eml"
    except Exception:
        root = None
        eml_dir = None

    # Build results with thumbnail info
    results = []
    for a in atts:
        payload = a["part"].get_payload(decode=True)
        thumb_hash = None
        thumb_path = None
        if payload and eml_dir and is_supported_type(a["content_type"]):
            thumb_hash = attachment_content_hash(payload)[:16]
            tp = get_thumbnail_path(eml_dir, thumb_hash)
            if tp.exists():
                thumb_path = str(tp.relative_to(root)) if root else str(tp)

        results.append({
            "filename": a["filename"],
            "content_type": a["content_type"],
            "size": a["size"],
            "thumbnail_hash": thumb_hash,
            "thumbnail_path": thumb_path,
        })

    if as_json:
        print(json_mod.dumps(results, indent=2))
    else:
        if not results:
            echo("No attachments")
            return

        # Calculate column widths based on content
        name_w = max(len(r["filename"]) for r in results)
        type_w = max(len(r["content_type"]) for r in results)

        echo(f"Attachments ({len(results)}):")
        for r in results:
            size_str = humanize.naturalsize(r["size"], binary=True)
            thumb_info = f"  [{r['thumbnail_hash']}]" if r["thumbnail_path"] else ""
            echo(f"  {r['filename']:<{name_w}}  {r['content_type']:<{type_w}}  {size_str:>10}{thumb_info}")


@attachments.command("extract")
@argument("eml_path", type=click.Path(exists=True))
@argument("attachment_name")
@option('-o', '--output', 'out_path', type=click.Path(), help="Output path (default: attachment filename)")
def attachments_extract(eml_path: str, attachment_name: str, out_path: str | None):
    """Extract an attachment from an .eml file."""
    path = Path(eml_path)
    with open(path, "rb") as f:
        msg = email.message_from_binary_file(f)

    atts = get_attachments(msg)

    # Find matching attachment
    matches = [a for a in atts if a["filename"] == attachment_name]
    if not matches:
        # Try partial match
        matches = [a for a in atts if attachment_name.lower() in a["filename"].lower()]

    if not matches:
        err(f"Attachment not found: {attachment_name}")
        err("Available attachments:")
        for a in atts:
            err(f"  {a['filename']}")
        sys.exit(1)

    if len(matches) > 1:
        err(f"Multiple matches for '{attachment_name}':")
        for a in matches:
            err(f"  {a['filename']}")
        err("Please specify exact filename")
        sys.exit(1)

    att = matches[0]
    data = att["part"].get_payload(decode=True)

    output = Path(out_path) if out_path else Path(att["filename"])
    output.write_bytes(data)
    echo(f"Extracted: {output} ({humanize.naturalsize(len(data), binary=True)})")


@attachments.command("add")
@argument("eml_path", type=click.Path(exists=True))
@argument("file_path", type=click.Path(exists=True))
@option('-k', '--keep', is_flag=True, help="Keep original file (don't delete when SHA changes)")
@option('-n', '--name', 'att_name', help="Attachment filename (default: file basename)")
@option('-o', '--output', 'out_path', type=click.Path(), help="Output .eml path (overrides SHA logic)")
def attachments_add(eml_path: str, file_path: str, keep: bool, att_name: str | None, out_path: str | None):
    """Add an attachment to an .eml file."""
    eml = Path(eml_path)
    file = Path(file_path)

    with open(eml, "rb") as f:
        msg = email.message_from_binary_file(f)

    # Read new attachment
    data = file.read_bytes()
    filename = att_name or file.name
    content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"

    # Get existing attachments
    existing = get_attachments(msg)
    attachments_list = [
        (a["filename"], a["content_type"], a["part"].get_payload(decode=True))
        for a in existing
    ]
    attachments_list.append((filename, content_type, data))

    # Rebuild message
    new_msg = rebuild_message_with_attachments(msg, attachments_list)
    new_content = new_msg.as_bytes()

    # Determine output path
    if out_path:
        output = Path(out_path)
        delete_original = False
    else:
        output, delete_original = compute_eml_output_path(eml, new_content, keep)

    # Write output
    with open(output, "wb") as f:
        f.write(new_content)

    # Delete original if needed (SHA-based filename changed)
    if delete_original and output != eml:
        eml.unlink()
        echo(f"Added {filename} ({humanize.naturalsize(len(data), binary=True)})")
        echo(f"  {eml.name} -> {output.name}")
    else:
        echo(f"Added {filename} ({humanize.naturalsize(len(data), binary=True)}) to {output}")


@attachments.command("replace")
@argument("eml_path", type=click.Path(exists=True))
@argument("attachment_name")
@argument("file_path", type=click.Path(exists=True))
@option('-k', '--keep', is_flag=True, help="Keep original file (don't delete when SHA changes)")
@option('-n', '--name', 'new_name', help="New attachment filename (default: keep original)")
@option('-o', '--output', 'out_path', type=click.Path(), help="Output .eml path (overrides SHA logic)")
def attachments_replace(
    eml_path: str,
    attachment_name: str,
    file_path: str,
    keep: bool,
    new_name: str | None,
    out_path: str | None,
):
    """Replace an attachment in an .eml file."""
    eml = Path(eml_path)
    file = Path(file_path)

    with open(eml, "rb") as f:
        msg = email.message_from_binary_file(f)

    atts = get_attachments(msg)

    # Find matching attachment
    found_idx = None
    for i, a in enumerate(atts):
        if a["filename"] == attachment_name:
            found_idx = i
            break
        if attachment_name.lower() in a["filename"].lower():
            found_idx = i

    if found_idx is None:
        err(f"Attachment not found: {attachment_name}")
        err("Available attachments:")
        for a in atts:
            err(f"  {a['filename']}")
        sys.exit(1)

    # Read replacement file
    data = file.read_bytes()
    filename = new_name or atts[found_idx]["filename"]
    content_type = mimetypes.guess_type(filename)[0] or atts[found_idx]["content_type"]

    # Build new attachments list
    attachments_list = []
    for i, a in enumerate(atts):
        if i == found_idx:
            attachments_list.append((filename, content_type, data))
        else:
            attachments_list.append((
                a["filename"],
                a["content_type"],
                a["part"].get_payload(decode=True),
            ))

    # Rebuild message
    new_msg = rebuild_message_with_attachments(msg, attachments_list)
    new_content = new_msg.as_bytes()

    # Determine output path
    if out_path:
        output = Path(out_path)
        delete_original = False
    else:
        output, delete_original = compute_eml_output_path(eml, new_content, keep)

    # Write output
    with open(output, "wb") as f:
        f.write(new_content)

    old_size = atts[found_idx]["size"]
    size_change = f"{humanize.naturalsize(old_size, binary=True)} -> {humanize.naturalsize(len(data), binary=True)}"

    # Delete original if needed (SHA-based filename changed)
    if delete_original and output != eml:
        eml.unlink()
        echo(f"Replaced {attachment_name} ({size_change})")
        echo(f"  {eml.name} -> {output.name}")
    else:
        echo(f"Replaced {attachment_name} ({size_change}) in {output}")


@attachments.command("remove")
@argument("eml_path", type=click.Path(exists=True))
@argument("attachment_name")
@option('-k', '--keep', is_flag=True, help="Keep original file (don't delete when SHA changes)")
@option('-o', '--output', 'out_path', type=click.Path(), help="Output .eml path (overrides SHA logic)")
def attachments_remove(eml_path: str, attachment_name: str, keep: bool, out_path: str | None):
    """Remove an attachment from an .eml file."""
    eml = Path(eml_path)

    with open(eml, "rb") as f:
        msg = email.message_from_binary_file(f)

    atts = get_attachments(msg)

    # Find matching attachment
    found_idx = None
    for i, a in enumerate(atts):
        if a["filename"] == attachment_name:
            found_idx = i
            break
        if attachment_name.lower() in a["filename"].lower():
            found_idx = i

    if found_idx is None:
        err(f"Attachment not found: {attachment_name}")
        err("Available attachments:")
        for a in atts:
            err(f"  {a['filename']}")
        sys.exit(1)

    # Build new attachments list without the removed one
    attachments_list = [
        (a["filename"], a["content_type"], a["part"].get_payload(decode=True))
        for i, a in enumerate(atts) if i != found_idx
    ]

    # Rebuild message
    new_msg = rebuild_message_with_attachments(msg, attachments_list)
    new_content = new_msg.as_bytes()

    # Determine output path
    if out_path:
        output = Path(out_path)
        delete_original = False
    else:
        output, delete_original = compute_eml_output_path(eml, new_content, keep)

    # Write output
    with open(output, "wb") as f:
        f.write(new_content)

    removed = atts[found_idx]
    removed_info = f"{removed['filename']} ({humanize.naturalsize(removed['size'], binary=True)})"

    # Delete original if needed (SHA-based filename changed)
    if delete_original and output != eml:
        eml.unlink()
        echo(f"Removed {removed_info}")
        echo(f"  {eml.name} -> {output.name}")
    else:
        echo(f"Removed {removed_info} from {output}")


# -----------------------------------------------------------------------------
# Thumbnail subcommands
# -----------------------------------------------------------------------------

@attachments.group(cls=AliasGroup, aliases={'l': 'list', 'ls': 'list', 'g': 'generate', 'd': 'delete'})
def thumbnail():
    """Manage attachment thumbnails."""
    pass


@thumbnail.command("list")
@option('-a', '--all', 'show_all', is_flag=True, help="Show all thumbnails (not just recent)")
@option('-j', '--json', 'as_json', is_flag=True, help="Output as JSON")
def thumbnail_list(show_all: bool, as_json: bool):
    """List cached thumbnails."""
    import json as json_mod

    from ..config import get_eml_root
    from ..thumbnails import get_thumbnail_dir

    try:
        root = get_eml_root()
    except Exception as e:
        err(f"Not in an eml project: {e}")
        sys.exit(1)

    thumb_dir = get_thumbnail_dir(root / ".eml")
    thumbs = sorted(thumb_dir.glob("*.webp"), key=lambda p: p.stat().st_mtime, reverse=True)

    if not show_all:
        thumbs = thumbs[:20]

    if as_json:
        result = [
            {
                "hash": t.stem,
                "path": str(t),
                "size": t.stat().st_size,
                "mtime": t.stat().st_mtime,
            }
            for t in thumbs
        ]
        print(json_mod.dumps(result, indent=2))
    else:
        if not thumbs:
            echo("No cached thumbnails")
            return
        echo(f"Thumbnails ({len(thumbs)}{'+' if not show_all else ''}):")
        for t in thumbs:
            size_str = humanize.naturalsize(t.stat().st_size, binary=True)
            echo(f"  {t.stem}  {size_str:>8}")


@thumbnail.command("generate")
@argument("eml_path", type=click.Path(exists=True))
@argument("attachment_name", required=False)
@option('-f', '--force', is_flag=True, help="Regenerate even if thumbnail exists")
@option('-j', '--json', 'as_json', is_flag=True, help="Output as JSON")
def thumbnail_generate(eml_path: str, attachment_name: str | None, force: bool, as_json: bool):
    """Generate thumbnail(s) for attachment(s) in an .eml file.

    If ATTACHMENT_NAME is provided, generate for that attachment only.
    Otherwise, generate for all supported attachments.
    """
    import json as json_mod

    from ..config import get_eml_root
    from ..thumbnails import (
        attachment_content_hash,
        get_or_create_thumbnail,
        get_thumbnail_path,
        is_supported_type,
    )

    try:
        root = get_eml_root()
    except Exception as e:
        err(f"Not in an eml project: {e}")
        sys.exit(1)

    eml = Path(eml_path)
    with open(eml, "rb") as f:
        msg = email.message_from_binary_file(f)

    atts = get_attachments(msg)
    results = []

    for a in atts:
        filename = a["filename"]
        content_type = a["content_type"]

        # Filter by name if provided
        if attachment_name and filename != attachment_name:
            continue

        payload = a["part"].get_payload(decode=True)
        if not payload:
            results.append({"filename": filename, "status": "empty"})
            continue

        if not is_supported_type(content_type):
            results.append({"filename": filename, "status": "unsupported", "type": content_type})
            continue

        att_hash = attachment_content_hash(payload)
        thumb_path = get_thumbnail_path(root / ".eml", att_hash)

        # Delete existing if force
        if force and thumb_path.exists():
            thumb_path.unlink()

        # Generate
        thumb_data, was_cached = get_or_create_thumbnail(
            root / ".eml",
            content_type,
            payload,
        )

        if thumb_data:
            results.append({
                "filename": filename,
                "status": "cached" if was_cached else "generated",
                "hash": att_hash[:16],
                "size": len(thumb_data),
                "path": str(thumb_path),
            })
        else:
            results.append({"filename": filename, "status": "failed"})

    if as_json:
        print(json_mod.dumps(results, indent=2))
    else:
        for r in results:
            status = r["status"]
            if status == "generated":
                echo(f"  {r['filename']}: generated -> {r['hash']} ({humanize.naturalsize(r['size'], binary=True)})")
            elif status == "cached":
                echo(f"  {r['filename']}: cached ({r['hash']})")
            elif status == "unsupported":
                echo(f"  {r['filename']}: unsupported ({r['type']})")
            elif status == "failed":
                err(f"  {r['filename']}: failed")
            else:
                echo(f"  {r['filename']}: {status}")


@thumbnail.command("delete")
@argument("pattern")
@option('-n', '--dry-run', is_flag=True, help="Show what would be deleted")
def thumbnail_delete(pattern: str, dry_run: bool):
    """Delete cached thumbnail(s) by hash pattern.

    PATTERN can be a full hash prefix or glob pattern (e.g., "abc*", "*").
    """
    from ..config import get_eml_root
    from ..thumbnails import get_thumbnail_dir

    try:
        root = get_eml_root()
    except Exception as e:
        err(f"Not in an eml project: {e}")
        sys.exit(1)

    thumb_dir = get_thumbnail_dir(root / ".eml")

    # Support glob patterns
    if "*" in pattern:
        matches = list(thumb_dir.glob(f"{pattern}.webp"))
    else:
        # Exact prefix match
        matches = list(thumb_dir.glob(f"{pattern}*.webp"))

    if not matches:
        echo(f"No thumbnails matching '{pattern}'")
        return

    for thumb in matches:
        if dry_run:
            echo(f"Would delete: {thumb.stem}")
        else:
            thumb.unlink()
            echo(f"Deleted: {thumb.stem}")

    if not dry_run:
        echo(f"Deleted {len(matches)} thumbnail(s)")
