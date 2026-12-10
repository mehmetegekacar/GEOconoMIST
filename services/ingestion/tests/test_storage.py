from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from src.discovery import DatasetMetadata
from src.storage import S3Storage


BUCKET = "unit-test-bucket"
REGION = "us-east-1"
DATA = b"original zip bytes"
CHECKSUM = "abcdef0123456789abcdef0123456789"
METADATA = DatasetMetadata(
    "https://example.com/20261209154500.export.CSV.zip",
    "20261209154500.export.CSV.zip",
    len(DATA),
    CHECKSUM,
)
KEY = "raw/gdelt/events/year=2026/month=12/day=09/20261209154500.export.CSV.zip"


def client_error(code, status):
    return ClientError(
        {"Error": {"Code": code, "Message": "conditional write failed"},
         "ResponseMetadata": {"HTTPStatusCode": status}},
        "PutObject",
    )


def storage(client=None):
    return S3Storage(BUCKET, REGION, client or Mock())


def test_upload_puts_original_bytes_conditionally_with_checksum():
    client = Mock()
    assert storage(client).upload_dataset(METADATA, DATA) == KEY
    client.put_object.assert_called_once_with(
        Bucket=BUCKET,
        Key=KEY,
        Body=DATA,
        Metadata={"checksum": CHECKSUM},
        IfNoneMatch="*",
    )
    client.head_object.assert_not_called()


def test_matching_existing_object_is_idempotent():
    client = Mock()
    client.put_object.side_effect = client_error("PreconditionFailed", 412)
    client.head_object.return_value = {"Metadata": {"checksum": CHECKSUM.upper()}}
    assert storage(client).upload_dataset(METADATA, DATA) == KEY
    client.head_object.assert_called_once_with(Bucket=BUCKET, Key=KEY)


def test_different_existing_checksum_raises():
    client = Mock()
    client.put_object.side_effect = client_error("PreconditionFailed", 412)
    client.head_object.return_value = {"Metadata": {"checksum": "different"}}
    with pytest.raises(ValueError, match="different checksum"):
        storage(client).upload_dataset(METADATA, DATA)


def test_unrelated_s3_error_propagates_without_head_request():
    client = Mock()
    error = client_error("AccessDenied", 403)
    client.put_object.side_effect = error
    with pytest.raises(ClientError):
        storage(client).upload_dataset(METADATA, DATA)
    client.head_object.assert_not_called()


def test_invalid_filename_date_is_rejected_before_upload():
    client = Mock()
    invalid = DatasetMetadata("url", "not-a-date.zip", 1, CHECKSUM)
    with pytest.raises(ValueError, match="determine dataset date"):
        storage(client).upload_dataset(invalid, b"x")
    client.put_object.assert_not_called()
