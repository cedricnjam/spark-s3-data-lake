import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lake_etl import transforms as t  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("tests").config(
        "spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s
    s.stop()


def test_users_keep_latest_level(spark):
    plays = spark.createDataFrame(
        [("7", "A", "B", "F", "free", 1000), ("7", "A", "B", "F", "paid", 2000)],
        ["userId", "firstName", "lastName", "gender", "level", "ts"],
    )
    users = t.build_users(plays).collect()
    assert len(users) == 1 and users[0]["level"] == "paid" and users[0]["user_id"] == 7


def test_only_next_song_is_kept_and_time_is_derived(spark):
    raw = spark.createDataFrame(
        [("Home", 1542241824796), ("NextSong", 1542241824796)], ["page", "ts"]
    )
    plays = t.filter_plays(raw)
    assert plays.count() == 1
    row = t.build_time(plays).collect()[0]
    assert (row["month"], row["year"], row["week"]) == (11, 2018, 46)


def test_songplays_join_requires_artist_and_duration(spark):
    songs = spark.createDataFrame([("S1", "Hello", "A1", 2000, 100.0)],
                                  ["song_id", "title", "artist_id", "year", "duration"])
    artists = spark.createDataFrame([("A1", "Alice")], ["artist_id", "name"])
    plays = spark.createDataFrame(
        [("Hello", "Alice", 100.2, "7", "free", 1, "Paris", "UA", 1542241824796),
         ("Hello", "Mallory", 100.0, "8", "free", 2, "Paris", "UA", 1542241824796)],
        ["song", "artist", "length", "userId", "level", "sessionId", "location", "userAgent", "ts"],
    )
    plays = t.filter_plays(plays.withColumn("page", F.lit("NextSong")))
    rows = {r["user_id"]: r["song_id"] for r in t.build_songplays(plays, songs, artists).collect()}
    assert rows == {7: "S1", 8: None}
