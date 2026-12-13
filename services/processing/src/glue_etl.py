"""AWS Glue job for normalizing GDELT Events 2.0 archives."""

from __future__ import annotations

import hashlib
import io
import logging
import sys
import zipfile
from datetime import datetime, timezone
from typing import Iterator

from pyspark import RDD
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

LOG = logging.getLogger("gdelt-glue-etl")
RAW_PREFIX = "raw/gdelt/events/"
OUTPUT_PREFIX = "processed/gdelt/events/"

# GDELT Events 2.0 fixed-width tab-separated record, in the published order.
COLUMNS = [
    "GlobalEventID", "SQLDATE", "MonthYear", "Year", "FractionDate",
    "Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1KnownGroupCode",
    "Actor1EthnicCode", "Actor1Religion1Code", "Actor1Religion2Code",
    "Actor1Type1Code", "Actor1Type2Code", "Actor1Type3Code",
    "Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2KnownGroupCode",
    "Actor2EthnicCode", "Actor2Religion1Code", "Actor2Religion2Code",
    "Actor2Type1Code", "Actor2Type2Code", "Actor2Type3Code",
    "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
    "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone",
    "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode",
    "Actor1Geo_ADM1Code", "Actor1Geo_ADM2Code", "Actor1Geo_Lat",
    "Actor1Geo_Long", "Actor1Geo_FeatureID", "Actor2Geo_Type",
    "Actor2Geo_FullName", "Actor2Geo_CountryCode", "Actor2Geo_ADM1Code",
    "Actor2Geo_ADM2Code", "Actor2Geo_Lat", "Actor2Geo_Long",
    "Actor2Geo_FeatureID", "ActionGeo_Type", "ActionGeo_FullName",
    "ActionGeo_CountryCode", "ActionGeo_ADM1Code", "ActionGeo_ADM2Code",
    "ActionGeo_Lat", "ActionGeo_Long", "ActionGeo_FeatureID", "DATEADDED",
    "SOURCEURL",
]
assert len(COLUMNS) == 61

# Integer fields retain their source representation until a safe cast is applied.
INTEGER_COLUMNS = [
    "GlobalEventID", "MonthYear", "Year", "IsRootEvent", "QuadClass",
    "NumMentions", "NumSources", "NumArticles", "Actor1Geo_Type",
    "Actor2Geo_Type", "ActionGeo_Type",
]
DOUBLE_COLUMNS = [
    "FractionDate", "GoldsteinScale", "AvgTone", "Actor1Geo_Lat",
    "Actor1Geo_Long", "Actor2Geo_Lat", "Actor2Geo_Long", "ActionGeo_Lat",
    "ActionGeo_Long",
]


def archive_id(key: str) -> str:
    """Return a stable, path-safe identifier for one raw S3 object."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]


def extract_archive(
    key_and_modified: tuple[str, datetime], bucket: str
) -> Iterator[tuple[str, datetime, str]]:
    """Yield source key, stable S3 ingestion time, and each archived CSV line."""
    import boto3

    key, last_modified = key_and_modified
    client = boto3.client("s3")
    response = client.get_object(Bucket=bucket, Key=key)
    with response["Body"] as body:
        data = body.read()
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        for filename in archive.namelist():
            if filename.upper().endswith(".CSV"):
                with archive.open(filename) as file:
                    for line in file:
                        yield key, last_modified, line.decode("utf-8", errors="replace").rstrip("\r\n")


def raw_schema() -> StructType:
    return StructType([StructField(name, StringType(), True) for name in COLUMNS] + [
        StructField("source_archive", StringType(), False),
        StructField("source_ingested_at", StringType(), False),
    ])


def transform_records(
    rows: RDD, spark: SparkSession
) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Parse rows, cast values safely, and split accepted and rejected records.

    ``rows`` contains ``(key, LastModified, tab_separated_line)`` tuples.
    Optional malformed numbers become null; malformed event IDs/dates are rejected.
    """
    parsed = rows.map(
        lambda item: (
            item[0], item[1].astimezone(timezone.utc).isoformat(), item[2].split("\t")
        )
    )
    malformed_width = parsed.filter(lambda item: len(item[2]) != len(COLUMNS)).count()
    shaped = parsed.filter(lambda item: len(item[2]) == len(COLUMNS)).map(
        lambda item: tuple(item[2]) + (archive_id(item[0]), item[1])
    )
    raw = spark.createDataFrame(shaped, schema=raw_schema())

    # Trim whitespace and treat empty strings as missing without coercing categorical
    # codes, whose leading zeroes are meaningful (for example EventCode="010").
    for name in COLUMNS:
        raw = raw.withColumn(
            name,
            F.when(F.length(F.trim(F.col(name))) == 0, F.lit(None)).otherwise(F.trim(F.col(name))),
        )

    typed = raw
    for name in INTEGER_COLUMNS:
        typed = typed.withColumn(name, F.expr(f"try_cast(`{name}` AS BIGINT)"))
    for name in DOUBLE_COLUMNS:
        typed = typed.withColumn(name, F.expr(f"try_cast(`{name}` AS DOUBLE)"))
    typed = (
        typed.withColumn(
            "SQLDATE",
            F.to_date(F.try_to_timestamp(F.col("SQLDATE"), F.lit("yyyyMMdd"))),
        )
        .withColumn(
            "DATEADDED",
            F.try_to_timestamp(F.col("DATEADDED"), F.lit("yyyyMMddHHmmss")),
        )
        .withColumn("source_ingested_at", F.to_timestamp("source_ingested_at"))
        .withColumn("ingestion_year", F.year("source_ingested_at"))
        .withColumn("ingestion_month", F.month("source_ingested_at"))
        .withColumn("ingestion_day", F.dayofmonth("source_ingested_at"))
    )

    rejected = typed.filter(
        F.col("GlobalEventID").isNull()
        | (F.col("GlobalEventID") <= 0)
        | F.col("SQLDATE").isNull()
        | F.col("DATEADDED").isNull()
        | F.col("source_ingested_at").isNull()
    )
    accepted = typed.filter(
        F.col("GlobalEventID").isNotNull()
        & (F.col("GlobalEventID") > 0)
        & F.col("SQLDATE").isNotNull()
        & F.col("DATEADDED").isNotNull()
        & F.col("source_ingested_at").isNotNull()
    )
    rejected_count = rejected.count()
    accepted_count = accepted.count()
    stats = {
        "malformed_width": malformed_width,
        "rejected_invalid_id_or_timestamp": rejected_count,
        "rejected_total": malformed_width + rejected_count,
        "accepted_before_deduplication": accepted_count,
    }
    return accepted, rejected, stats


def write_processed(data: DataFrame, output: str) -> None:
    """Write Snappy Parquet, replacing only touched archive/date partitions."""
    (data.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day", "source_archive")
        .parquet(output))


def run_job() -> None:
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "S3_BUCKET", "MAX_FILES"])
    bucket = args["S3_BUCKET"]
    max_files = int(args["MAX_FILES"])
    if max_files < 1:
        raise ValueError("MAX_FILES must be a positive integer")

    # Keep Glue's standard initialization and the raw S3 prefix/list extraction path.
    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    s3 = boto3.client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket,
        Prefix=RAW_PREFIX,
        PaginationConfig={"MaxItems": max_files},
    )
    archives = [
        (obj["Key"], obj["LastModified"])
        for page in pages
        for obj in page.get("Contents", [])
        if obj["Key"].lower().endswith(".zip")
    ][:max_files]
    LOG.info("Discovered %d archives (MAX_FILES=%d)", len(archives), max_files)
    if not archives:
        raise RuntimeError(f"No GDELT archives found under s3://{bucket}/{RAW_PREFIX}")

    source_rows = sc.parallelize(archives, numSlices=len(archives)).flatMap(
        lambda item: extract_archive(item, bucket)
    ).persist()
    accepted, rejected, stats = transform_records(source_rows, spark)
    # A source-key partition makes reruns replace only that archive's output. Dynamic
    # partition overwrite leaves other archive and date partitions untouched.
    unique = accepted.dropDuplicates(["GlobalEventID", "source_archive"])
    unique_count = unique.count()
    stats["duplicates_removed"] = stats["accepted_before_deduplication"] - unique_count
    stats["accepted_written"] = unique_count
    LOG.info("GDELT ETL statistics: %s", stats)
    LOG.warning(
        "Rejected records: %d (invalid ID/timestamp: %d, malformed width: %d)",
        stats["rejected_total"],
        stats["rejected_invalid_id_or_timestamp"],
        stats["malformed_width"],
    )

    output = f"s3://{bucket}/{OUTPUT_PREFIX}"
    write_processed(unique, output)
    source_rows.unpersist()
    LOG.info("Wrote %d deduplicated records to %s", unique_count, output)
    job.commit()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_job()
