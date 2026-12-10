from dataclasses import dataclass
import re
from urllib.parse import urlsplit

import requests


@dataclass
class DatasetMetadata:
    url: str
    filename: str
    size: int
    checksum: str


def fetch_manifest() -> str:
    """Fetch the latest GDELT update manifest as text."""
    response = requests.get(
        "https://data.gdeltproject.org/gdeltv2/lastupdate.txt",
        timeout=(5, 30),
    )
    response.raise_for_status()
    return response.text


def discover_events() -> DatasetMetadata:
    """Fetch the manifest and return its unique Events export dataset."""
    datasets = parse_manifest(fetch_manifest())
    matches = [
        dataset
        for dataset in datasets
        if dataset.filename.endswith(".export.CSV.zip")
    ]
    if not matches:
        raise ValueError("No Events dataset ending in '.export.CSV.zip' was found")
    if len(matches) > 1:
        raise ValueError(
            f"Multiple Events datasets ending in '.export.CSV.zip' were found "
            f"({len(matches)} matches)"
        )
    return matches[0]


def parse_manifest(manifest: str) -> list[DatasetMetadata]:
    """Parse whitespace-delimited size, MD5 checksum, and URL entries."""
    datasets: list[DatasetMetadata] = []
    for line_number, line in enumerate(manifest.splitlines(), start=1):
        if not line.strip():
            continue

        fields = line.split()
        if len(fields) != 3:
            raise ValueError(
                f"Malformed manifest entry on line {line_number}: expected "
                "file size, MD5 checksum, and URL"
            )

        size_text, checksum, url = fields
        try:
            size = int(size_text)
        except ValueError as exc:
            raise ValueError(
                f"Malformed manifest entry on line {line_number}: "
                f"invalid file size {size_text!r}"
            ) from exc

        if size <= 0:
            raise ValueError(
                f"Malformed manifest entry on line {line_number}: "
                "file size must be a positive integer"
            )

        if re.fullmatch(r"[0-9a-fA-F]{32}", checksum) is None:
            raise ValueError(
                f"Malformed manifest entry on line {line_number}: "
                "MD5 checksum must contain exactly 32 hexadecimal characters"
            )

        parsed_url = urlsplit(url)
        filename = parsed_url.path.rsplit("/", maxsplit=1)[-1]
        if (
            parsed_url.scheme.lower() not in {"http", "https"}
            or not parsed_url.netloc
            or not parsed_url.hostname
            or not filename
        ):
            raise ValueError(
                f"Malformed manifest entry on line {line_number}: "
                "URL must be HTTP or HTTPS and include a filename"
            )

        datasets.append(DatasetMetadata(url, filename, size, checksum))

    return datasets
