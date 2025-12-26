"""On-demand thumbnail generation for email attachments.

Thumbnails are cached by attachment content hash, so identical attachments
(e.g., company logos reused across many emails) share a single thumbnail.
"""

import hashlib
import io
from pathlib import Path

from PIL import Image

THUMBNAIL_SIZE = (200, 200)
THUMBNAIL_FORMAT = "WEBP"
THUMBNAIL_QUALITY = 80

# Image types we can generate thumbnails for
SUPPORTED_IMAGE_TYPES = {
    "image/jpeg",
    "image/png",
    "image/gif",
    "image/webp",
    "image/bmp",
    "image/tiff",
}


def get_thumbnail_dir(eml_dir: Path) -> Path:
    """Get the thumbnails directory, creating it if needed."""
    thumb_dir = eml_dir / "thumbnails"
    thumb_dir.mkdir(parents=True, exist_ok=True)
    return thumb_dir


def attachment_content_hash(data: bytes) -> str:
    """Compute SHA256 hash of attachment content."""
    return hashlib.sha256(data).hexdigest()


def get_thumbnail_path(eml_dir: Path, content_hash: str) -> Path:
    """Get the path where a thumbnail would be stored."""
    # Use first 16 chars of hash for filename (plenty for uniqueness)
    return get_thumbnail_dir(eml_dir) / f"{content_hash[:16]}.webp"


def is_supported_type(content_type: str) -> bool:
    """Check if we can generate a thumbnail for this content type."""
    return content_type.lower() in SUPPORTED_IMAGE_TYPES


def generate_thumbnail(image_data: bytes) -> bytes | None:
    """Generate a thumbnail from image data.

    Args:
        image_data: Raw image bytes

    Returns:
        WebP thumbnail bytes, or None if generation fails
    """
    try:
        with Image.open(io.BytesIO(image_data)) as img:
            # Convert to RGB if necessary (e.g., RGBA, P mode)
            if img.mode in ("RGBA", "P"):
                # Create white background for transparency
                background = Image.new("RGB", img.size, (255, 255, 255))
                if img.mode == "P":
                    img = img.convert("RGBA")
                background.paste(img, mask=img.split()[3] if len(img.split()) > 3 else None)
                img = background
            elif img.mode != "RGB":
                img = img.convert("RGB")

            # Generate thumbnail (preserves aspect ratio)
            img.thumbnail(THUMBNAIL_SIZE, Image.Resampling.LANCZOS)

            # Save to bytes
            output = io.BytesIO()
            img.save(output, format=THUMBNAIL_FORMAT, quality=THUMBNAIL_QUALITY)
            return output.getvalue()
    except Exception:
        return None


def get_or_create_thumbnail(
    eml_dir: Path,
    content_type: str,
    attachment_data: bytes,
) -> tuple[bytes | None, bool]:
    """Get cached thumbnail or generate a new one.

    Thumbnails are cached by attachment content hash, so identical attachments
    across different emails share a single thumbnail.

    Args:
        eml_dir: Path to .eml directory
        content_type: MIME type of the attachment
        attachment_data: Raw attachment bytes

    Returns:
        (thumbnail_bytes, was_cached) - thumbnail bytes and whether it was from cache
    """
    if not is_supported_type(content_type):
        return None, False

    att_hash = attachment_content_hash(attachment_data)
    thumb_path = get_thumbnail_path(eml_dir, att_hash)

    # Check cache
    if thumb_path.exists():
        try:
            return thumb_path.read_bytes(), True
        except Exception:
            pass

    # Generate thumbnail
    thumb_data = generate_thumbnail(attachment_data)
    if thumb_data is None:
        return None, False

    # Cache it
    try:
        thumb_path.write_bytes(thumb_data)
    except Exception:
        pass  # Cache write failure is non-fatal

    return thumb_data, False
