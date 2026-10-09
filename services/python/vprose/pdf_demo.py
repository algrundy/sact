"""Local-only bridge until Vextract emits document-text-v1 from PDFs."""

from __future__ import annotations

import hashlib
import subprocess
import unicodedata
from pathlib import Path


def from_pdf(path: Path) -> dict:
    source = path.read_bytes()
    digest = hashlib.sha256(source).hexdigest()
    completed = subprocess.run(
        ["pdftotext", "-layout", str(path), "-"],
        check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=90,
    )
    parts = completed.stdout.decode("utf-8", errors="strict").split("\f")
    if not parts[-1].strip():
        parts.pop()
    if not parts or any(not page.strip() for page in parts):
        raise ValueError("PDF has an empty or unreadable text page; OCR may be needed")
    pages = []
    chunks = []
    cursor = 0
    for number, part in enumerate(parts, 1):
        # This is the first canonical text artifact, not a map to PDF bytes.
        normalized = unicodedata.normalize("NFC", part)
        chunks.append(normalized)
        pages.append({
            "page": number, "start": cursor, "end": cursor + len(normalized),
            "evidence_ref": f"pdf:sha256:{digest}#page={number}",
        })
        cursor += len(normalized)
    return {
        "schema_version": 1,
        "artifact_id": f"sha256:{digest}",
        "document_id": f"document:sha256:{digest}",
        "canonical_text": "".join(chunks),
        "pages": pages,
    }
