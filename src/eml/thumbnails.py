"""On-demand thumbnail generation for email attachments.

Thumbnails are cached by attachment content hash, so identical attachments
(e.g., company logos reused across many emails) share a single thumbnail.
"""

import hashlib
import io
import zipfile
from pathlib import Path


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

SUPPORTED_PDF_TYPES = {
    "application/pdf",
}

SUPPORTED_VIDEO_TYPES = {
    "video/mp4",
    "video/quicktime",  # .mov
    "video/x-msvideo",  # .avi
    "video/webm",
    "video/x-matroska",  # .mkv
    "video/mpeg",
}

# Office Open XML formats (ZIP-based, contain embedded thumbnails)
SUPPORTED_OFFICE_TYPES = {
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",  # .docx
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",  # .xlsx
    "application/vnd.openxmlformats-officedocument.presentationml.presentation",  # .pptx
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
    ct = content_type.lower()
    return (
        ct in SUPPORTED_IMAGE_TYPES
        or ct in SUPPORTED_PDF_TYPES
        or ct in SUPPORTED_VIDEO_TYPES
        or ct in SUPPORTED_OFFICE_TYPES
    )


def generate_image_thumbnail(image_data: bytes) -> bytes | None:
    """Generate a thumbnail from image data.

    Args:
        image_data: Raw image bytes

    Returns:
        WebP thumbnail bytes, or None if generation fails
    """
    from PIL import Image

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


def generate_pdf_thumbnail(pdf_data: bytes) -> bytes | None:
    """Generate a thumbnail from PDF first page.

    Args:
        pdf_data: Raw PDF bytes

    Returns:
        WebP thumbnail bytes, or None if generation fails
    """
    import fitz  # PyMuPDF
    from PIL import Image

    try:
        doc = fitz.open(stream=pdf_data, filetype="pdf")
        if doc.page_count == 0:
            doc.close()
            return None

        # Render first page
        page = doc[0]
        # Scale to fit thumbnail size while maintaining aspect ratio
        zoom = min(THUMBNAIL_SIZE[0] / page.rect.width, THUMBNAIL_SIZE[1] / page.rect.height)
        mat = fitz.Matrix(zoom, zoom)
        pix = page.get_pixmap(matrix=mat, alpha=False)
        doc.close()

        # Convert to PIL Image then to WebP
        img = Image.frombytes("RGB", (pix.width, pix.height), pix.samples)
        output = io.BytesIO()
        img.save(output, format=THUMBNAIL_FORMAT, quality=THUMBNAIL_QUALITY)
        return output.getvalue()
    except Exception:
        return None


def generate_office_thumbnail(office_data: bytes) -> bytes | None:
    """Generate a thumbnail from Office Open XML file.

    OOXML files (.docx, .xlsx, .pptx) are ZIP archives that often contain
    an embedded thumbnail at docProps/thumbnail.jpeg.

    Args:
        office_data: Raw Office file bytes

    Returns:
        WebP thumbnail bytes, or None if no embedded thumbnail
    """
    try:
        zf = zipfile.ZipFile(io.BytesIO(office_data))
        # Check common thumbnail locations
        thumb_paths = [
            "docProps/thumbnail.jpeg",
            "docProps/thumbnail.png",
            "docProps/thumbnail.wmf",
            "docProps/thumbnail.emf",
        ]
        for tp in thumb_paths:
            if tp in zf.namelist():
                thumb_data = zf.read(tp)
                zf.close()
                # WMF/EMF need conversion, JPEG/PNG can use generate_image_thumbnail
                if tp.endswith(('.jpeg', '.png')):
                    return generate_image_thumbnail(thumb_data)
                # Skip WMF/EMF for now (would need additional conversion)
                return None
        zf.close()
        return None
    except Exception:
        return None


def generate_video_thumbnail(video_data: bytes) -> bytes | None:
    """Generate a thumbnail from video using PyAV.

    Extracts the middle frame of the video for a representative thumbnail.

    Args:
        video_data: Raw video bytes

    Returns:
        WebP thumbnail bytes, or None if generation fails
    """
    import av
    from PIL import Image

    try:
        container = av.open(io.BytesIO(video_data))
        stream = container.streams.video[0]

        # Calculate middle timestamp
        duration = float(container.duration) / av.time_base if container.duration else 0
        if duration > 0:
            middle_time = duration / 2
            container.seek(int(middle_time * av.time_base))

        # Decode and grab the first frame after seek
        for frame in container.decode(video=0):
            img = frame.to_image()
            container.close()

            # Convert to RGB if needed and generate thumbnail
            if img.mode != "RGB":
                img = img.convert("RGB")
            img.thumbnail(THUMBNAIL_SIZE, Image.Resampling.LANCZOS)

            output = io.BytesIO()
            img.save(output, format=THUMBNAIL_FORMAT, quality=THUMBNAIL_QUALITY)
            return output.getvalue()

        container.close()
        return None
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
    ct = content_type.lower()
    if not is_supported_type(ct):
        return None, False

    att_hash = attachment_content_hash(attachment_data)
    thumb_path = get_thumbnail_path(eml_dir, att_hash)

    # Check cache
    if thumb_path.exists():
        try:
            return thumb_path.read_bytes(), True
        except Exception:
            pass

    # Generate thumbnail based on content type
    if ct in SUPPORTED_PDF_TYPES:
        thumb_data = generate_pdf_thumbnail(attachment_data)
    elif ct in SUPPORTED_VIDEO_TYPES:
        thumb_data = generate_video_thumbnail(attachment_data)
    elif ct in SUPPORTED_OFFICE_TYPES:
        thumb_data = generate_office_thumbnail(attachment_data)
    else:
        thumb_data = generate_image_thumbnail(attachment_data)

    if thumb_data is None:
        return None, False

    # Cache it
    try:
        thumb_path.write_bytes(thumb_data)
    except Exception:
        pass  # Cache write failure is non-fatal

    return thumb_data, False
