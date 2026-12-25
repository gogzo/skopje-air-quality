import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.append(str(Path(__file__).resolve().parent.parent / "src"))
from cleaning import clean

SKOPJE = "41.9961,21.4316"
BELGIUM = "50.854,2.86"


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def run(spark, *readings):
    """Clean some made-up readings. Anything not given gets a normal value."""
    normal = {
        "sensorId": "A",
        "measure_type": "pm10",
        "stamp": "2026-12-18T10:00:00+01:00",
        "position": SKOPJE,
        "value": "49",
        "fetched_at": "2026-12-18T12:00:00+00:00",
        "source_file": "test.json",
    }
    schema = ", ".join(f"{name} STRING" for name in normal)
    rows = [tuple({**normal, **r}.values()) for r in readings]
    good, bad = clean(spark.createDataFrame(rows, schema))
    return good.collect(), bad.collect()


def test_normal_reading_is_kept(spark):
    good, bad = run(spark, {})
    assert len(good) == 1 and len(bad) == 0
    assert good[0]["value"] == 49.0


def test_newest_copy_wins(spark):
    good, _ = run(
        spark,
        {"value": "49", "fetched_at": "2026-12-18T12:00:00+00:00"},
        {"value": "52", "fetched_at": "2026-12-18T13:00:00+00:00"},
    )
    assert len(good) == 1
    assert good[0]["value"] == 52.0


@pytest.mark.parametrize("reading, reason", [
    ({"value": "abc"}, "value_not_numeric"),
    ({"stamp": "not a date"}, "bad_timestamp"),
    ({"stamp": "2099-01-01T00:00:00+01:00"}, "timestamp_in_future"),
    ({"value": "-5"}, "negative_pm"),
    ({"position": BELGIUM}, "outside_skopje"),
])
def test_bad_reading_goes_to_quarantine(spark, reading, reason):
    good, bad = run(spark, reading)
    assert len(good) == 0
    assert bad[0]["quarantine_reason"] == reason


def test_negative_temperature_is_fine(spark):
    good, bad = run(spark, {"measure_type": "temperature", "value": "-5"})
    assert len(good) == 1 and len(bad) == 0


def test_zero_pm_is_flagged_but_kept(spark):
    good, _ = run(spark, {"value": "0"})
    assert good[0]["flag_zero_pm"] is True
