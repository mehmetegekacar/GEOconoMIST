from hashlib import md5
from unittest.mock import Mock, patch

import pytest
import requests

from src.discovery import DatasetMetadata
from src.download import download_dataset


DATA = b"dataset bytes"
METADATA = DatasetMetadata(
    "https://example.com/dataset.zip",
    "dataset.zip",
    len(DATA),
    md5(DATA).hexdigest(),
)


def test_download_dataset_returns_verified_bytes():
    response = Mock()
    response.content = DATA

    with patch("src.download.requests.get", return_value=response) as get:
        assert download_dataset(METADATA) == DATA

    get.assert_called_once_with(METADATA.url, timeout=(5, 60))
    response.raise_for_status.assert_called_once_with()


def test_download_dataset_upgrades_http_url_to_https():
    response = Mock()
    response.content = DATA
    metadata = DatasetMetadata(
        "http://example.com/dataset.zip?download=1",
        METADATA.filename,
        METADATA.size,
        METADATA.checksum,
    )

    with patch("src.download.requests.get", return_value=response) as get:
        assert download_dataset(metadata) == DATA

    get.assert_called_once_with(
        "https://example.com/dataset.zip?download=1",
        timeout=(5, 60),
    )


@pytest.mark.parametrize("url", ["ftp://example.com/dataset.zip", "file:///dataset.zip"])
def test_download_dataset_rejects_unsupported_schemes(url):
    metadata = DatasetMetadata(url, METADATA.filename, METADATA.size, METADATA.checksum)

    with patch("src.download.requests.get") as get:
        with pytest.raises(ValueError, match="Unsupported dataset URL scheme"):
            download_dataset(metadata)

    get.assert_not_called()


def test_download_dataset_raises_for_http_errors():
    response = Mock()
    response.raise_for_status.side_effect = requests.HTTPError("server error")
    with patch("src.download.requests.get", return_value=response):
        with pytest.raises(requests.HTTPError, match="server error"):
            download_dataset(METADATA)


def test_download_dataset_propagates_timeouts():
    with patch(
        "src.download.requests.get",
        side_effect=requests.Timeout("request timed out"),
    ):
        with pytest.raises(requests.Timeout, match="request timed out"):
            download_dataset(METADATA)


def test_download_dataset_rejects_size_mismatch():
    response = Mock()
    response.content = b"short"
    with patch("src.download.requests.get", return_value=response):
        with pytest.raises(ValueError, match="Downloaded size mismatch"):
            download_dataset(METADATA)


def test_download_dataset_rejects_checksum_mismatch():
    response = Mock()
    response.content = DATA
    metadata = DatasetMetadata(METADATA.url, METADATA.filename, len(DATA), "0" * 32)
    with patch("src.download.requests.get", return_value=response):
        with pytest.raises(ValueError, match="MD5 checksum mismatch"):
            download_dataset(metadata)
