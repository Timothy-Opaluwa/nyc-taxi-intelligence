"""Streaming file checksum utilities."""

import base64
import hashlib

from dataclasses import dataclass
from pathlib import Path

import google_crc32c


@dataclass(frozen=True)
class FileChecksums:
    """Checksums calculated from local file content."""

    size_bytes: int
    sha256: str
    crc32c: str


def calculate_file_checksums(
    path: Path,
    chunk_size: int = 1024 * 1024
) -> FileChecksums:
    """Calculate SHA-256 and CRC32C in one file scan."""

    path = Path(path)

    if not path.is_file():
        raise FileNotFoundError(
            f"File not found: {path}"
        )

    if chunk_size <= 0:
        raise ValueError(
            "Chunk size must be greater than zero"
        )

    sha256 = hashlib.sha256()
    crc32c = google_crc32c.Checksum()

    size_bytes = 0

    with path.open("rb") as file:

        while True:

            chunk = file.read(chunk_size)

            if not chunk:
                break

            sha256.update(chunk)
            crc32c.update(chunk)

            size_bytes += len(chunk)

    crc32c_base64 = base64.b64encode(
        crc32c.digest()
    ).decode("ascii")

    return FileChecksums(
        size_bytes=size_bytes,
        sha256=sha256.hexdigest(),
        crc32c=crc32c_base64
    )


def main():
    """Verify checksums for the January source file."""

    from ingestion.config import load_config
    from ingestion.discovery import discover_files
    from ingestion.downloader import download_file

    config = load_config()

    source = discover_files(
        start_year=2024,
        start_month=1,
        end_year=2024,
        end_month=1,
        base_url=config.settings["source"]["base_url"],
        taxi_type="yellow"
    )[0]

    download = download_file(source, config)

    checksums = calculate_file_checksums(
        download.path
    )

    print("=" * 65)
    print("LOCAL FILE CHECKSUM VERIFICATION")
    print("=" * 65)

    print(f"Filename: {source.filename}")
    print(f"Size bytes: {checksums.size_bytes:,}")
    print(f"SHA-256: {checksums.sha256}")
    print(f"CRC32C: {checksums.crc32c}")

    print("-" * 65)
    print("CHECKSUM CALCULATION: SUCCESS")
    print("=" * 65)


if __name__ == "__main__":
    main()