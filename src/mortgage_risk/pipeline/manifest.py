"""Load manifest: a small JSON ledger of what was loaded into Bronze.

One entry per file type and quarter, for example "perf/2025Q1". An output
folder alone does not prove a load finished, so the pipeline trusts an output
only when the manifest says it succeeded for the same source file content.

Limitation: the manifest is a local file for one pipeline run at a time. It is
not safe for several processes writing at once.
"""

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path


def utc_now() -> str:
    """Return the current UTC time as ISO-8601 text."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def file_sha256(path: Path) -> str:
    """Return the SHA-256 fingerprint of a file without loading it into memory.

    Args:
        path: File to fingerprint.

    Returns:
        64 hexadecimal characters.
    """
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def load_manifest(path: Path) -> dict:
    """Read the manifest, or return an empty one on the first run.

    Args:
        path: JSON file.

    Returns:
        A dictionary of entries.
    """
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def save_manifest(path: Path, manifest: dict) -> None:
    """Write the manifest so that a crash cannot leave it half written.

    Args:
        path: JSON file.
        manifest: All entries.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    # Renaming is atomic: readers see either the old file or the new one.
    os.replace(temporary, path)


def is_up_to_date(entry: dict | None, checksum: str, output_path: Path) -> bool:
    """Decide whether a load can be skipped.

    Args:
        entry: Manifest entry of this file type and quarter, if any.
        checksum: Fingerprint of the current source file.
        output_path: Folder where the Parquet files should be.

    Returns:
        True only if the last load succeeded, the source has not changed and
        Spark's completion marker is still in the output folder.
    """
    return (
        entry is not None
        and entry["status"] == "succeeded"
        and entry["source_sha256"] == checksum
        and (output_path / "_SUCCESS").exists()
    )