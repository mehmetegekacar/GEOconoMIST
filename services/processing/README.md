# GDELT processing job

`src/glue_etl.py` is an AWS Glue 6.0 Spark job for the tab-separated CSV inside
the raw GDELT Events 2.0 ZIP archives. It keeps the standard Glue `SparkContext`,
`GlueContext`, and `Job` initialization, and reads only from
`s3://$S3_BUCKET/raw/gdelt/events/`. The `MAX_FILES` argument limits the number
of ZIP objects selected.

## Output and schema

The transformation uses the official 61 Events 2.0 fields and order. The raw
codes remain strings, which preserves values such as `010` and `01`. Identifiers
and count fields are cast to 64-bit integers; measured values and coordinates
are doubles; `SQLDATE` becomes a date and `DATEADDED` becomes a timestamp.
Empty strings become null. Optional malformed numbers become null, while rows
with an invalid/nonpositive event identifier, invalid event date, invalid
`DATEADDED`, or the wrong field count are rejected and included in logged
statistics.

Output is Snappy-compressed Parquet under
`s3://$S3_BUCKET/processed/gdelt/events/`. Hive partitions are
`ingestion_year`, `ingestion_month`, and `ingestion_day`, derived in UTC from
the source S3 object's `LastModified` timestamp. A stable hash of the raw S3 key
is also used as a source partition. This gives each input object a deterministic
write target: Spark's dynamic partition overwrite replaces that archive's
partition on retry and leaves other archives and dates in place. Duplicate
event IDs within an archive are collapsed before writing. No bucket-wide or
prefix-wide cleanup is performed.

## Run and develop

Glue supplies the AWS Glue and Spark runtime. Pass the required job arguments
`--S3_BUCKET <bucket>` and `--MAX_FILES <count>` alongside Glue's `--JOB_NAME`.
The job commits only after the Parquet write completes. It is not run or
deployed by this repository's CI.

For local transformation tests, install `requirements-dev.txt` with Java 17
available and run `python -m pytest` from this directory. The GitHub Actions
processing workflow runs the same test suite against PySpark 4.1.1.
