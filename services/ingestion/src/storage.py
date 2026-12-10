"""S3 storage for immutable GDELT dataset archives."""

import logging
import re
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

from src.discovery import DatasetMetadata

logger = logging.getLogger(__name__)


class S3Storage:
    """Store source dataset ZIPs in S3 without replacing existing objects."""

    def __init__(self, bucket: str, region: str, s3_client=None) -> None:
        if not bucket:
            raise ValueError("bucket must not be empty")
        if not region:
            raise ValueError("region must not be empty")
        self.bucket = bucket
        self.region = region
        self.s3_client = s3_client or boto3.client("s3", region_name=region)

    @staticmethod
    def _object_key(filename: str) -> str:
        # GDELT filenames begin with a timestamp such as 20261209154500.
        match = re.match(r"^(\d{4})(\d{2})(\d{2})", filename)
        if match is None:
            raise ValueError(f"Cannot determine dataset date from filename {filename!r}")
        year, month, day = match.groups()
        if not 1 <= int(month) <= 12 or not 1 <= int(day) <= 31:
            raise ValueError(f"Invalid dataset date in filename {filename!r}")
        return f"raw/gdelt/events/year={year}/month={month}/day={day}/{filename}"

    def upload_dataset(self, metadata: DatasetMetadata, data: bytes) -> str:
        """Upload the original archive bytes, accepting only identical duplicates."""
        key = self._object_key(metadata.filename)
        checksum = metadata.checksum.lower()
        try:
            self.s3_client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                Metadata={"checksum": checksum},
                IfNoneMatch="*",
            )
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = error.response.get("Error", {}).get("Code")
            if status not in (409, 412) and code not in (
                "ConditionalRequestConflict",
                "PreconditionFailed",
            ):
                logger.exception("Failed to upload dataset s3://%s/%s", self.bucket, key)
                raise

            try:
                existing = self.s3_client.head_object(Bucket=self.bucket, Key=key)
            except Exception:
                logger.exception("Failed to inspect existing dataset s3://%s/%s", self.bucket, key)
                raise
            existing_checksum = existing.get("Metadata", {}).get("checksum", "").lower()
            if existing_checksum != checksum:
                logger.error(
                    "Dataset collision at s3://%s/%s: existing checksum differs",
                    self.bucket,
                    key,
                )
                raise ValueError(
                    f"An object already exists at {key} with a different checksum"
                ) from error
            logger.info("Dataset already exists with matching checksum: s3://%s/%s", self.bucket, key)
            return key
        except Exception:
            logger.exception("Failed to upload dataset s3://%s/%s", self.bucket, key)
            raise

        logger.info("Uploaded dataset to s3://%s/%s", self.bucket, key)
        return key

    def list_dataset_filenames(
        self, start: datetime, end: datetime
    ) -> set[str]:
        """List object filenames in the UTC half-open interval [start, end)."""
        if start.tzinfo is None or end.tzinfo is None:
            raise ValueError("Date range bounds must be timezone-aware")
        start = start.astimezone(timezone.utc)
        end = end.astimezone(timezone.utc)
        if end <= start:
            raise ValueError("Date range end must be after start")

        filenames: set[str] = set()
        day = start.date()
        paginator = self.s3_client.get_paginator("list_objects_v2")
        while datetime.combine(day, datetime.min.time(), timezone.utc) < end:
            prefix = (
                f"raw/gdelt/events/year={day:%Y}/month={day:%m}/day={day:%d}/"
            )
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
                for item in page.get("Contents", []):
                    key = item.get("Key", "")
                    if key.startswith(prefix):
                        filenames.add(key.rsplit("/", 1)[-1])
            day += timedelta(days=1)
        return filenames
