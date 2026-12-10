from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import pytest

from src.backfill import HISTORICAL_MANIFEST_URL, plan_backfill
from src.storage import S3Storage

UTC = timezone.utc
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
CHECKSUM = "abcdef0123456789abcdef0123456789"


def manifest_line(timestamp, suffix="export.CSV.zip"):
    filename = f"{timestamp}.{suffix}"
    return f"123 {CHECKSUM} https://data.gdeltproject.org/gdeltv2/{filename}"


def ranged_response(content, requested_bytes):
    start = max(len(content) - requested_bytes, 0)
    body = content[start:]
    response = Mock()
    response.status_code = 206
    response.headers = {
        "Content-Range": f"bytes {start}-{len(content) - 1}/{len(content)}"
    }
    response.content = body
    return response


def test_plan_requests_range_validates_and_sorts_missing_events():
    content = "\n".join(
        [
            manifest_line("20261210115000"),  # 10 minutes old: too recent
            manifest_line("20261210110000", "mentions.CSV.zip"),
            manifest_line("20261210112000"),
            manifest_line("20261210090000"),
            manifest_line("20261209110000"),  # outside 24 hours
        ]
    ).encode() + b"\n"
    response = ranged_response(content, 100_000)
    storage = Mock()
    storage.list_dataset_filenames.return_value = {"20261210112000.export.CSV.zip"}

    with patch("src.backfill.requests.get", return_value=response) as get:
        missing = plan_backfill(storage, now=NOW)

    assert [item.filename for item in missing] == ["20261210090000.export.CSV.zip"]
    assert get.call_args.args == (HISTORICAL_MANIFEST_URL,)
    assert get.call_args.kwargs == {
        "headers": {"Range": "bytes=-100000", "Accept-Encoding": "identity"},
        "timeout": (5, 60),
    }
    response.close.assert_called_once_with()
    storage.list_dataset_filenames.assert_called_once_with(
        NOW - timedelta(hours=24), NOW - timedelta(minutes=35) + timedelta(microseconds=1)
    )


def test_malformed_manifest_entries_between_valid_entries_are_skipped_and_counted(caplog):
    caplog.set_level("INFO", logger="src.backfill")
    malformed = "12 invalid https://example.com/20261210100000.export.CSV.zip"
    content = "\n".join(
        [
            manifest_line("20261209113000"),  # establishes lookback coverage
            malformed,
            manifest_line("20261210100000"),
            manifest_line("20261210110000"),
            manifest_line("20261210113000"),  # establishes age-boundary coverage
        ]
    ).encode() + b"\n"
    response = ranged_response(content, 100_000)
    storage = Mock()
    storage.list_dataset_filenames.return_value = set()

    with patch("src.backfill.requests.get", return_value=response):
        result = plan_backfill(storage, now=NOW)

    assert [item.filename for item in result] == [
        "20261210100000.export.CSV.zip",
        "20261210110000.export.CSV.zip",
    ]
    assert f"line 2 in retrieved range: {malformed}" in caplog.text
    assert "MD5 checksum" in caplog.text
    assert "discovered=2 existing=0 missing=2 malformed=1" in caplog.text


def test_plan_supports_configurable_lookback_and_empty_eligible_window():
    storage = Mock()
    with patch("src.backfill.requests.get") as get:
        assert plan_backfill(
            storage,
            now=NOW,
            lookback=timedelta(minutes=20),
            minimum_age=timedelta(minutes=35),
        ) == []
    get.assert_not_called()
    storage.list_dataset_filenames.assert_not_called()


def test_expands_suffix_until_the_requested_window_is_covered():
    content = "\n".join(
        [
            manifest_line("20261209113000"),
            manifest_line("20261210100000"),
            manifest_line("20261210110000"),
            manifest_line("20261210113000"),  # establishes age-boundary coverage
        ]
    ).encode() + b"\n"
    first = ranged_response(content, 120)
    second = ranged_response(content, 240)
    third = ranged_response(content, 480)
    storage = Mock()
    storage.list_dataset_filenames.return_value = set()

    with patch("src.backfill.requests.get", side_effect=[first, second, third]) as get:
        missing = plan_backfill(
            storage, now=NOW, range_bytes=120, max_range_bytes=1000
        )

    assert len(get.call_args_list) == 3
    assert get.call_args_list[0].kwargs["headers"]["Range"] == "bytes=-120"
    assert get.call_args_list[1].kwargs["headers"]["Range"] == "bytes=-240"
    assert get.call_args_list[2].kwargs["headers"]["Range"] == "bytes=-480"
    assert missing[0].filename == "20261210100000.export.CSV.zip"


def test_fails_if_range_cap_cannot_cover_window():
    content = (manifest_line("20261210110000") + "\n").encode()
    response = ranged_response(content, 100)
    storage = Mock()
    with patch("src.backfill.requests.get", return_value=response):
        with pytest.raises(RuntimeError, match="does not cover the requested window"):
            plan_backfill(storage, now=NOW, range_bytes=100, max_range_bytes=100)
    storage.list_dataset_filenames.assert_not_called()


@pytest.mark.parametrize(
    ("status", "headers", "body", "error"),
    [
        (200, {}, b"manifest", "must return HTTP 206"),
        (206, {"Content-Range": "invalid"}, b"x", "Invalid Content-Range"),
        (206, {"Content-Range": "bytes 0-5/10"}, b"x", "does not match"),
    ],
)
def test_rejects_bad_partial_content_responses(status, headers, body, error):
    response = Mock(status_code=status, headers=headers, content=body)
    with patch("src.backfill.requests.get", return_value=response):
        from src.backfill import _fetch_manifest_suffix

        with pytest.raises((RuntimeError, ValueError), match=error):
            _fetch_manifest_suffix("https://example.com/manifest", 100)
    response.close.assert_called_once_with()


def test_s3_listing_uses_date_prefixes_and_paginates():
    client = Mock()
    paginator = Mock()
    client.get_paginator.return_value = paginator
    paginator.paginate.side_effect = [
        [
            {"Contents": [{"Key": "raw/gdelt/events/year=2026/month=12/day=09/a.zip"}]},
            {"Contents": [{"Key": "raw/gdelt/events/year=2026/month=12/day=09/b.zip"}]},
        ],
        [{"Contents": [{"Key": "raw/gdelt/events/year=2026/month=12/day=10/c.zip"}]}],
    ]
    storage = S3Storage("test-bucket", "us-east-1", client)

    names = storage.list_dataset_filenames(
        datetime(2026, 12, 9, 23, tzinfo=UTC),
        datetime(2026, 12, 11, tzinfo=UTC),
    )

    assert names == {"a.zip", "b.zip", "c.zip"}
    assert paginator.paginate.call_args_list[0].kwargs == {
        "Bucket": "test-bucket",
        "Prefix": "raw/gdelt/events/year=2026/month=12/day=09/",
    }
    assert paginator.paginate.call_args_list[1].kwargs["Prefix"] == (
        "raw/gdelt/events/year=2026/month=12/day=10/"
    )


def test_s3_listing_requires_aware_ordered_range():
    storage = S3Storage("test-bucket", "us-east-1", Mock())
    with pytest.raises(ValueError, match="timezone-aware"):
        storage.list_dataset_filenames(datetime(2026, 1, 1), datetime(2026, 1, 2))
    with pytest.raises(ValueError, match="after start"):
        storage.list_dataset_filenames(
            datetime(2026, 1, 2, tzinfo=UTC), datetime(2026, 1, 1, tzinfo=UTC)
        )
