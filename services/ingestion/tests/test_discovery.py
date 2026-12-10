from unittest.mock import Mock, patch

import pytest
import requests

from src.discovery import (
    DatasetMetadata,
    discover_events,
    fetch_manifest,
    parse_manifest,
)


def test_fetch_manifest_returns_response_text():
    response = Mock()
    response.text = "manifest contents"

    with patch("src.discovery.requests.get", return_value=response) as get:
        assert fetch_manifest() == "manifest contents"

    get.assert_called_once_with(
        "https://data.gdeltproject.org/gdeltv2/lastupdate.txt",
        timeout=(5, 30),
    )
    response.raise_for_status.assert_called_once_with()


def test_fetch_manifest_raises_for_http_errors():
    response = Mock()
    response.raise_for_status.side_effect = requests.HTTPError("server error")

    with patch("src.discovery.requests.get", return_value=response):
        with pytest.raises(requests.HTTPError, match="server error"):
            fetch_manifest()


def test_fetch_manifest_propagates_timeouts():
    with patch(
        "src.discovery.requests.get",
        side_effect=requests.Timeout("request timed out"),
    ):
        with pytest.raises(requests.Timeout, match="request timed out"):
            fetch_manifest()


def test_dataset_metadata_dataclass_is_preserved():
    metadata = DatasetMetadata("url", "file", 1, "checksum")

    assert metadata.filename == "file"


def test_parse_manifest_extracts_metadata_from_valid_lines():
    manifest = (
        "123 abcdef0123456789abcdef0123456789 "
        "https://example.com/data.csv\n"
        "456 0123456789abcdef0123456789abcdef https://example.com/other.zip"
    )

    assert parse_manifest(manifest) == [
        DatasetMetadata(
            "https://example.com/data.csv",
            "data.csv",
            123,
            "abcdef0123456789abcdef0123456789",
        ),
        DatasetMetadata(
            "https://example.com/other.zip",
            "other.zip",
            456,
            "0123456789abcdef0123456789abcdef",
        ),
    ]


def test_parse_manifest_ignores_empty_lines():
    assert parse_manifest("\n  \n") == []
    assert parse_manifest(
        "12 abcdef0123456789abcdef0123456789 https://example.com/data.csv\n\n"
    ) == [
        DatasetMetadata(
            "https://example.com/data.csv",
            "data.csv",
            12,
            "abcdef0123456789abcdef0123456789",
        )
    ]


@pytest.mark.parametrize(
    "line",
    [
        "missing fields",
        "not-a-size abcdef0123456789abcdef0123456789 https://example.com/file",
        "12 abcdef0123456789abcdef0123456789 https://example.com/",
    ],
)
def test_parse_manifest_rejects_malformed_entries(line):
    with pytest.raises(ValueError, match="Malformed manifest entry on line 1"):
        parse_manifest(line)


@pytest.mark.parametrize(
    ("size", "checksum", "url", "message"),
    [
        ("0", "abcdef0123456789abcdef0123456789", "https://example.com/file", "positive"),
        ("-1", "abcdef0123456789abcdef0123456789", "https://example.com/file", "positive"),
        ("1", "bad-checksum", "https://example.com/file", "MD5 checksum"),
        ("1", "abcdef0123456789abcdef0123456789", "ftp://example.com/file", "HTTP or HTTPS"),
        ("1", "abcdef0123456789abcdef0123456789", "https://example.com/", "filename"),
    ],
)
def test_parse_manifest_validates_fields(size, checksum, url, message):
    with pytest.raises(ValueError, match=message):
        parse_manifest(f"{size} {checksum} {url}")


def test_discover_events_returns_unique_events_export():
    manifest = """12 abcdef0123456789abcdef0123456789 https://example.com/20261209.export.CSV.zip
34 0123456789abcdef0123456789abcdef https://example.com/20261209.mentions.CSV.zip"""
    with patch("src.discovery.fetch_manifest", return_value=manifest):
        assert discover_events() == DatasetMetadata(
            "https://example.com/20261209.export.CSV.zip",
            "20261209.export.CSV.zip",
            12,
            "abcdef0123456789abcdef0123456789",
        )


def test_discover_events_raises_when_no_events_dataset_exists():
    manifest = "12 abcdef0123456789abcdef0123456789 https://example.com/20261209.mentions.CSV.zip"
    with patch("src.discovery.fetch_manifest", return_value=manifest):
        with pytest.raises(ValueError, match="No Events dataset"):
            discover_events()


def test_discover_events_raises_when_multiple_events_datasets_exist():
    manifest = """12 abcdef0123456789abcdef0123456789 https://example.com/one.export.CSV.zip
34 0123456789abcdef0123456789abcdef https://example.com/two.export.CSV.zip"""
    with patch("src.discovery.fetch_manifest", return_value=manifest):
        with pytest.raises(ValueError, match="Multiple Events datasets"):
            discover_events()
