"""Automated tests for source file downloading."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from ingestion.discovery import discover_files

from ingestion.downloader import (
    download_file,
    is_retryable_error,
    IncompleteDownloadError
)


@pytest.fixture
def source():
    """Create an isolated source file definition."""

    return discover_files(
        start_year=2024,
        start_month=1,
        end_year=2024,
        end_month=1,
        base_url="https://example.com/trip-data",
        taxi_type="yellow"
    )[0]


@pytest.fixture
def config(tmp_path):
    """Create isolated downloader configuration."""

    local_dir = tmp_path / "raw"
    existing_dir = tmp_path / "existing"

    local_dir.mkdir()
    existing_dir.mkdir()

    return SimpleNamespace(
        local_data_dir=local_dir,
        existing_data_dir=existing_dir,
        settings={
            "download": {
                "connect_timeout_seconds": 1,
                "read_timeout_seconds": 1,
                "max_attempts": 3,
                "retry_min_wait_seconds": 0,
                "retry_max_wait_seconds": 0,
                "chunk_size_bytes": 1024
            },
            "validation": {
                "minimum_file_size_bytes": 1024
            }
        }
    )


@pytest.fixture
def content():
    """Generate synthetic downloadable content."""

    return b"A" * 2048


def mock_response(content, content_length=None):
    """Simulate an HTTP streaming response."""

    response = MagicMock()

    response.__enter__.return_value = response
    response.__exit__.return_value = False

    response.headers = {
        "Content-Length": str(
            len(content)
            if content_length is None
            else content_length
        )
    }

    response.iter_content.side_effect = (
        lambda chunk_size: iter(
            content[i:i + chunk_size]
            for i in range(
                0,
                len(content),
                chunk_size
            )
        )
    )

    return response


def test_project_cache_reuse(
    config,
    source,
    content,
    monkeypatch
):

    path = config.local_data_dir / source.filename
    path.write_bytes(content)

    request = MagicMock()

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.path == path
    assert result.source == "project_cache"
    assert result.size_bytes == len(content)

    request.assert_not_called()


def test_existing_local_file_reuse(
    config,
    source,
    content,
    monkeypatch
):

    path = config.existing_data_dir / source.filename
    path.write_bytes(content)

    request = MagicMock()

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.path == path
    assert result.source == "existing_local"

    request.assert_not_called()


def test_project_cache_takes_precedence(
    config,
    source,
    content,
    monkeypatch
):

    project_file = (
        config.local_data_dir / source.filename
    )

    existing_file = (
        config.existing_data_dir / source.filename
    )

    project_file.write_bytes(content)
    existing_file.write_bytes(content)

    request = MagicMock()

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.path == project_file
    assert result.source == "project_cache"

    request.assert_not_called()


def test_successful_remote_download(
    config,
    source,
    content,
    monkeypatch
):

    request = MagicMock(
        return_value=mock_response(content)
    )

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.source == "remote_download"
    assert result.filename == source.filename
    assert result.size_bytes == len(content)
    assert result.path.read_bytes() == content

    assert not list(
        config.local_data_dir.glob("*.part")
    )

    request.assert_called_once()

    arguments = request.call_args.kwargs

    assert arguments["stream"] is True
    assert arguments["timeout"] == (1, 1)


def test_remote_download_without_content_length(
    config,
    source,
    content,
    monkeypatch
):

    response = mock_response(content)
    response.headers = {}

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        MagicMock(return_value=response)
    )

    result = download_file(source, config)

    assert result.path.read_bytes() == content
    assert result.size_bytes == len(content)


def test_retry_after_connection_failure(
    config,
    source,
    content,
    monkeypatch
):

    request = MagicMock(
        side_effect=[
            requests.exceptions.ConnectionError(
                "Temporary network failure"
            ),
            mock_response(content)
        ]
    )

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.source == "remote_download"
    assert result.path.read_bytes() == content
    assert request.call_count == 2


def test_retry_after_timeout(
    config,
    source,
    content,
    monkeypatch
):

    request = MagicMock(
        side_effect=[
            requests.exceptions.Timeout(
                "Temporary timeout"
            ),
            mock_response(content)
        ]
    )

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.size_bytes == len(content)
    assert request.call_count == 2


def test_incomplete_download_recovery(
    config,
    source,
    content,
    monkeypatch
):

    incomplete_response = mock_response(
        content[:1024],
        content_length=len(content)
    )

    complete_response = mock_response(content)

    request = MagicMock(
        side_effect=[
            incomplete_response,
            complete_response
        ]
    )

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    result = download_file(source, config)

    assert result.path.read_bytes() == content
    assert request.call_count == 2

    assert not list(
        config.local_data_dir.glob("*.part")
    )


def test_retry_limit(
    config,
    source,
    monkeypatch
):

    request = MagicMock(
        side_effect=requests.exceptions.ConnectionError(
            "Persistent network failure"
        )
    )

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    with pytest.raises(Exception) as error:

        download_file(source, config)

    # Tenacity may propagate the original exception
    # or wrap it in a RetryError.

    from tenacity import RetryError

    assert isinstance(
        error.value,
        (
            requests.exceptions.ConnectionError,
            RetryError
        )
    )

    assert request.call_count == 3

    assert not (
        config.local_data_dir / source.filename
    ).exists()

    assert not list(
        config.local_data_dir.glob("*.part")
    )


def test_http_404_not_retried(
    config,
    source,
    monkeypatch
):

    response = mock_response(b"")

    http_response = requests.Response()
    http_response.status_code = 404

    response.raise_for_status.side_effect = (
        requests.exceptions.HTTPError(
            "File not found",
            response=http_response
        )
    )

    request = MagicMock(return_value=response)

    monkeypatch.setattr(
        "ingestion.downloader.requests.get",
        request
    )

    with pytest.raises(
        requests.exceptions.HTTPError
    ):

        download_file(source, config)

    assert request.call_count == 1

    assert not (
        config.local_data_dir / source.filename
    ).exists()


@pytest.mark.parametrize(
    "status_code,expected",
    [
        (400, False),
        (401, False),
        (403, False),
        (404, False),
        (408, True),
        (429, True),
        (500, True),
        (502, True),
        (503, True),
        (504, True)
    ]
)
def test_http_retry_classification(
    status_code,
    expected
):

    response = requests.Response()
    response.status_code = status_code

    error = requests.exceptions.HTTPError(
        "HTTP error",
        response=response
    )

    assert is_retryable_error(error) == expected


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.ConnectionError(
            "Connection failed"
        ),
        requests.exceptions.Timeout(
            "Timeout"
        ),
        requests.exceptions.ChunkedEncodingError(
            "Interrupted stream"
        ),
        IncompleteDownloadError(
            "Incomplete download"
        )
    ]
)
def test_retryable_exceptions(error):

    assert is_retryable_error(error) is True


def test_unexpected_error_not_retryable():

    assert is_retryable_error(
        ValueError("Unexpected error")
    ) is False