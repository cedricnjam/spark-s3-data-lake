"""Pure DataFrame transformations (no I/O) so they can be tested on a local Spark session."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_songs(raw_songs: DataFrame) -> DataFrame:
    return raw_songs.select("song_id", "title", "artist_id", "year", "duration").dropDuplicates(
        ["song_id"]
    )


def build_artists(raw_songs: DataFrame) -> DataFrame:
    return (
        raw_songs.select(
            "artist_id",
            F.col("artist_name").alias("name"),
            F.col("artist_location").alias("location"),
            F.col("artist_latitude").alias("latitude"),
            F.col("artist_longitude").alias("longitude"),
        )
        .dropna(subset=["artist_id"])
        .dropDuplicates(["artist_id"])
    )


def filter_plays(raw_events: DataFrame) -> DataFrame:
    """Keep NextSong events and derive a proper timestamp from epoch milliseconds."""
    return raw_events.filter(F.col("page") == "NextSong").withColumn(
        "start_time", (F.col("ts") / 1000).cast("timestamp")
    )


def build_users(plays: DataFrame) -> DataFrame:
    """One row per user holding the level of the user's most recent play."""
    latest = (
        plays.withColumn(
            "rn",
            F.row_number().over(Window.partitionBy("userId").orderBy(F.col("ts").desc())),
        )
        .filter("rn = 1")
        .select(
            F.col("userId").cast("int").alias("user_id"),
            F.col("firstName").alias("first_name"),
            F.col("lastName").alias("last_name"),
            "gender",
            "level",
        )
    )
    return latest


def build_time(plays: DataFrame) -> DataFrame:
    return (
        plays.select("start_time")
        .dropDuplicates()
        .withColumn("hour", F.hour("start_time"))
        .withColumn("day", F.dayofmonth("start_time"))
        .withColumn("week", F.weekofyear("start_time"))
        .withColumn("month", F.month("start_time"))
        .withColumn("year", F.year("start_time"))
        .withColumn("weekday", F.dayofweek("start_time"))
    )


def build_songplays(plays: DataFrame, songs: DataFrame, artists: DataFrame) -> DataFrame:
    """Match events to songs on title, artist name and duration (not on title alone)."""
    catalogue = songs.join(artists.select("artist_id", "name"), "artist_id")
    joined = plays.join(
        catalogue,
        (plays.song == catalogue.title)
        & (plays.artist == catalogue.name)
        & (F.abs(plays.length - catalogue.duration) < 1.0),
        how="left",
    )
    return joined.select(
        F.monotonically_increasing_id().alias("songplay_id"),
        "start_time",
        F.col("userId").cast("int").alias("user_id"),
        "level",
        "song_id",
        plays["artist"].alias("artist_name"),
        catalogue["artist_id"].alias("artist_id"),
        F.col("sessionId").alias("session_id"),
        "location",
        F.col("userAgent").alias("user_agent"),
        F.year("start_time").alias("year"),
        F.month("start_time").alias("month"),
    )
