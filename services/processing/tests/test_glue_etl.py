from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DateType, DoubleType, LongType, TimestampType

from src.glue_etl import COLUMNS, transform_records, write_processed


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("gdelt-glue-etl-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    yield session
    session.stop()


def record(**values):
    row = [""] * 61
    row[0] = "1234567890"
    row[1] = "20260102"
    row[2] = "202601"
    row[3] = "2026"
    row[4] = "2026.0055"
    row[25] = "1"
    row[26] = "010"
    row[27] = "010"
    row[28] = "01"
    row[29] = "1"
    row[30] = "-5.0"
    row[31] = "3"
    row[32] = "2"
    row[33] = "3"
    row[34] = "-1.25"
    row[35] = "1"
    row[41] = "52.5"
    row[42] = "13.4"
    row[43] = "2"
    row[51] = "3"
    row[59] = "20260102123456"
    for name, value in values.items():
        row[COLUMNS.index(name)] = value
    return "\t".join(row)


def transform(spark, rows):
    data = spark.sparkContext.parallelize(rows)
    return transform_records(data, spark)


def test_official_schema_and_typed_categoricals(spark):
    assert len(COLUMNS) == 61
    accepted, rejected, stats = transform(
        spark,
        [("raw/a.zip", datetime(2026, 1, 3, 0, tzinfo=timezone.utc), record())],
    )
    row = accepted.first()

    assert rejected.count() == 0
    assert stats["rejected_total"] == 0
    assert row.EventCode == "010"
    assert row.EventRootCode == "01"
    assert row.Actor1Geo_Type == 1
    assert row.GlobalEventID == 1234567890
    assert row.SQLDATE.isoformat() == "2026-01-02"
    timestamp = accepted.select(
        F.date_format("DATEADDED", "yyyy-MM-dd'T'HH:mm:ss").alias("DATEADDED_UTC")
    ).first().DATEADDED_UTC
    assert timestamp == "2026-01-02T12:34:56"
    assert (row.ingestion_year, row.ingestion_month, row.ingestion_day) == (2026, 1, 3)
    assert isinstance(accepted.schema["GlobalEventID"].dataType, LongType)
    assert isinstance(accepted.schema["SQLDATE"].dataType, DateType)
    assert isinstance(accepted.schema["DATEADDED"].dataType, TimestampType)
    assert isinstance(accepted.schema["AvgTone"].dataType, DoubleType)
    assert isinstance(accepted.schema["Actor1Geo_Type"].dataType, LongType)


def test_invalid_width_and_required_values_are_rejected(spark):
    ingestion_time = datetime(2026, 1, 3, tzinfo=timezone.utc)
    accepted, rejected, stats = transform(
        spark,
        [
            ("raw/a.zip", ingestion_time, record(GlobalEventID="not-an-id")),
            ("raw/b.zip", ingestion_time, record(DATEADDED="bad-timestamp")),
            ("raw/c.zip", ingestion_time, record(SQLDATE="bad-date")),
            ("raw/d.zip", ingestion_time, "too\tfew\tcolumns"),
        ],
    )
    assert accepted.count() == 0
    assert rejected.count() == 3
    assert stats["malformed_width"] == 1
    assert stats["rejected_invalid_id_or_timestamp"] == 3
    assert stats["rejected_total"] == 4


def test_optional_bad_numeric_is_null_and_empty_is_missing(spark):
    accepted, rejected, _ = transform(
        spark,
        [(
            "raw/a.zip",
            datetime(2026, 1, 3, tzinfo=timezone.utc),
            record(AvgTone="n/a", Actor1Name="   "),
        )],
    )
    row = accepted.first()
    assert rejected.count() == 0
    assert row.AvgTone is None
    assert row.Actor1Name is None


def test_reprocessing_replaces_only_matching_archive_partition(spark, tmp_path):
    ingestion_time = datetime(2026, 1, 3, tzinfo=timezone.utc)
    accepted, _, _ = transform(
        spark,
        [
            ("raw/a.zip", ingestion_time, record(GlobalEventID="111")),
            ("raw/b.zip", ingestion_time, record(GlobalEventID="222")),
        ],
    )
    output = str(tmp_path / "processed")
    write_processed(accepted, output)

    # Rerun archive A with a changed result. Its stable source partition is replaced;
    # archive B remains present and no duplicate from the first A run survives.
    rerun, _, _ = transform(
        spark,
        [("raw/a.zip", ingestion_time, record(GlobalEventID="333"))],
    )
    write_processed(rerun, output)
    result = spark.read.parquet(output).select("GlobalEventID", "source_archive")
    ids_by_source = {r.source_archive: r.GlobalEventID for r in result.collect()}
    assert len(ids_by_source) == 2
    assert ids_by_source[next(k for k in ids_by_source if k != rerun.first().source_archive)] == 222
    assert 333 in ids_by_source.values()


def test_malformed_optional_numeric_does_not_reject_row(spark):
    accepted, rejected, _ = transform(
        spark,
        [(
            "raw/a.zip",
            datetime(2026, 1, 3, tzinfo=timezone.utc),
            record(GoldsteinScale="broken", Actor1Geo_Lat="?"),
        )],
    )
    row = accepted.first()
    assert rejected.count() == 0
    assert row.GoldsteinScale is None
    assert row.Actor1Geo_Lat is None
