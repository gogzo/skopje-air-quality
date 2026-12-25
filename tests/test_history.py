from datetime import date

from history import build_history

SKOPJE = "41.9961,21.4316"
BELGIUM = "50.854,2.86"


def history(spark, *days):
    """Each day is (date, position, status) for one made-up sensor."""
    rows = [("A", pos, status, "My sensor", "4", day) for day, pos, status in days]
    df = spark.createDataFrame(
        rows, "sensorId STRING, position STRING, status STRING, description STRING, type STRING, snapshot_date STRING"
    )
    return build_history(df).orderBy("valid_from").collect()


def test_no_change_gives_one_version(spark):
    rows = history(spark, ("2026-12-25", SKOPJE, "ACTIVE"), ("2026-12-26", SKOPJE, "ACTIVE"))
    assert len(rows) == 1
    assert rows[0]["valid_to"] is None and rows[0]["is_current"]


def test_moved_sensor_keeps_both_versions(spark):
    old, new = history(
        spark,
        ("2026-12-25", BELGIUM, "ACTIVE"),
        ("2026-12-26", BELGIUM, "ACTIVE"),
        ("2026-12-28", SKOPJE, "ACTIVE"),
    )
    assert (old["position"], old["valid_from"], old["valid_to"]) == (BELGIUM, date(2026, 12, 25), date(2026, 12, 28))
    assert (new["position"], new["valid_from"], new["valid_to"]) == (SKOPJE, date(2026, 12, 28), None)
    assert not old["is_current"] and new["is_current"]


def test_going_back_to_an_old_status_is_a_new_version(spark):
    rows = history(
        spark,
        ("2026-12-25", SKOPJE, "ACTIVE"),
        ("2026-12-26", SKOPJE, "INACTIVE"),
        ("2026-12-27", SKOPJE, "ACTIVE"),
    )
    assert [r["status"] for r in rows] == ["ACTIVE", "INACTIVE", "ACTIVE"]
    assert sum(r["is_current"] for r in rows) == 1
