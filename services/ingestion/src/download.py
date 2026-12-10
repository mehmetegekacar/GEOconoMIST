"""Download and verify GDELT datasets."""

import hashlib
from urllib.parse import urlsplit

import requests

from src.discovery import DatasetMetadata


def download_dataset(metadata: DatasetMetadata) -> bytes:
    """Download a dataset over HTTPS and verify its size and MD5 checksum."""
    parsed_url = urlsplit(metadata.url)
    scheme = parsed_url.scheme.lower()
    if scheme == "http":
        download_url = parsed_url._replace(scheme="https").geturl()
    elif scheme == "https":
        download_url = metadata.url
    else:
        raise ValueError(
            f"Unsupported dataset URL scheme {parsed_url.scheme!r}; "
            "expected HTTP or HTTPS"
        )

    response = requests.get(download_url, timeout=(5, 60))
    response.raise_for_status()
    data = response.content

    if len(data) != metadata.size:
        raise ValueError(
            f"Downloaded size mismatch for {metadata.filename}: "
            f"expected {metadata.size} bytes, received {len(data)} bytes"
        )

    checksum = hashlib.md5(data).hexdigest()
    if checksum.lower() != metadata.checksum.lower():
        raise ValueError(
            f"MD5 checksum mismatch for {metadata.filename}: "
            f"expected {metadata.checksum}, received {checksum}"
        )

    return data
