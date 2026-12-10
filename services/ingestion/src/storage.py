"""S3 storage for immutable GDELT dataset archives."""

import logging
import re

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
