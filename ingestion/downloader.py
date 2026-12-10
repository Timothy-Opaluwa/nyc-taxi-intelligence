"""Resilient NYC Taxi source file downloader."""

import logging
import time

from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import requests

from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_random_exponential,
    before_sleep_log
)

from ingestion.config import PipelineConfig, load_config
from ingestion.discovery import SourceFile, discover_files


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DownloadResult:
    """Result of a source file retrieval."""

    path: Path
    filename: str
    source: str
    size_bytes: int
    duration_seconds: float


class IncompleteDownloadError(Exception):
    """Raised when a downloaded file is incomplete."""


def is_retryable_error(error: BaseException) -> bool:
    """Determine whether a failed download should be retried."""

    if isinstance(
        error,
        (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.ChunkedEncodingError,
            IncompleteDownloadError
        )
    ):
        return True

    if isinstance(error, requests.exceptions.HTTPError):

        if error.response is None:
            return False

        status = error.response.status_code

        return status in {408, 429} or 500 <= status < 600

    return False


def download_file(
    source_file: SourceFile,
    config: PipelineConfig
) -> DownloadResult:
    """Retrieve a local or remote source file."""

    start_time = time.perf_counter()

    filename = source_file.filename

    destination = config.local_data_dir / filename

    minimum_size = config.settings[
        "validation"
    ]["minimum_file_size_bytes"]

    # First check the project data directory.

    if (
        destination.is_file()
        and destination.stat().st_size >= minimum_size
    ):

        logger.info("Reusing project file: %s", filename)

        return DownloadResult(
            path=destination,
            filename=filename,
            source="project_cache",
            size_bytes=destination.stat().st_size,
            duration_seconds=round(
                time.perf_counter() - start_time, 3
            )
        )

    # Reuse previously downloaded training data.

    if config.existing_data_dir is not None:

        existing_file = (
            config.existing_data_dir / filename
        )

        if (
            existing_file.is_file()
            and existing_file.stat().st_size >= minimum_size
        ):

            logger.info(
                "Reusing existing source file: %s",
                filename
            )

            return DownloadResult(
                path=existing_file,
                filename=filename,
                source="existing_local",
                size_bytes=existing_file.stat().st_size,
                duration_seconds=round(
                    time.perf_counter() - start_time, 3
                )
            )

    # Download the file if it is unavailable locally.

    config.local_data_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    settings = config.settings["download"]

    @retry(
        stop=stop_after_attempt(
            settings["max_attempts"]
        ),
        wait=wait_random_exponential(
            multiplier=settings["retry_min_wait_seconds"],
            max=settings["retry_max_wait_seconds"]
        ),
        retry=retry_if_exception(is_retryable_error),
        before_sleep=before_sleep_log(
            logger,
            logging.WARNING
        ),
        reraise=True
    )
    def execute_download() -> int:

        temporary_file = destination.with_name(
            f"{filename}.{uuid4().hex}.part"
        )

        bytes_written = 0

        try:

            logger.info(
                "Downloading %s",
                source_file.source_url
            )

            with requests.get(
                source_file.source_url,
                stream=True,
                headers={"Accept-Encoding": "identity"},
                timeout=(
                    settings["connect_timeout_seconds"],
                    settings["read_timeout_seconds"]
                )
            ) as response:

                response.raise_for_status()

                content_length = response.headers.get(
                    "Content-Length"
                )

                expected_size = (
                    int(content_length)
                    if content_length
                    else None
                )

                with temporary_file.open("wb") as file:

                    for chunk in response.iter_content(
                        chunk_size=settings["chunk_size_bytes"]
                    ):

                        if chunk:
                            file.write(chunk)
                            bytes_written += len(chunk)

                if (
                    expected_size is not None
                    and bytes_written != expected_size
                ):

                    raise IncompleteDownloadError(
                        f"Expected {expected_size} bytes, "
                        f"received {bytes_written} bytes."
                    )

                if bytes_written < minimum_size:

                    raise IncompleteDownloadError(
                        f"Downloaded file is too small: "
                        f"{bytes_written} bytes."
                    )

            # Promote the completed temporary file.

            temporary_file.replace(destination)

            logger.info(
                "Download completed: %s (%s bytes)",
                filename,
                bytes_written
            )

            return bytes_written

        finally:

            temporary_file.unlink(missing_ok=True)

    size_bytes = execute_download()

    return DownloadResult(
        path=destination,
        filename=filename,
        source="remote_download",
        size_bytes=size_bytes,
        duration_seconds=round(
            time.perf_counter() - start_time, 3
        )
    )


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    config = load_config()

    files = discover_files(
        start_year=2024,
        start_month=1,
        end_year=2024,
        end_month=1,
        base_url=config.settings["source"]["base_url"]
    )

    result = download_file(files[0], config)

    print("=" * 60)
    print("NYC TAXI INTELLIGENCE - FILE RETRIEVAL")
    print("=" * 60)

    print(f"Filename: {result.filename}")
    print(f"Source: {result.source}")
    print(f"Path: {result.path}")
    print(f"Size bytes: {result.size_bytes:,}")
    print(f"Size MiB: {result.size_bytes / 1048576:.2f}")
    print(f"Duration: {result.duration_seconds:.3f} seconds")

    print("=" * 60)
    print("File retrieval completed successfully.")