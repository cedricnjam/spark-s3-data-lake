"""Spark job entry point: read raw JSON, write analytics tables as Parquet."""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import SparkSession

from . import transforms as t

log = logging.getLogger(__name__)


def create_spark_session(s3: bool) -> SparkSession:
    builder = SparkSession.builder.appName("spark-s3-data-lake").config(
        "spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "200")
    )
    if s3:
        # Credentials come from the default AWS provider chain (instance profile, env vars, ...).
        builder = builder.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.1")
    return builder.getOrCreate()


def run(spark: SparkSession, input_path: str, output_path: str) -> dict[str, int]:
    raw_songs = spark.read.json(f"{input_path.rstrip('/')}/song_data/*/*/*/*.json")
    raw_events = spark.read.json(f"{input_path.rstrip('/')}/log-data/*.json")
    out = output_path.rstrip("/")

    songs = t.build_songs(raw_songs)
    artists = t.build_artists(raw_songs)
    plays = t.filter_plays(raw_events)
    users = t.build_users(plays)
    time_dim = t.build_time(plays)
    songplays = t.build_songplays(plays, songs, artists)

    songs.write.mode("overwrite").partitionBy("year", "artist_id").parquet(f"{out}/songs")
    artists.write.mode("overwrite").parquet(f"{out}/artists")
    users.write.mode("overwrite").parquet(f"{out}/users")
    time_dim.write.mode("overwrite").partitionBy("year", "month").parquet(f"{out}/time")
    songplays.write.mode("overwrite").partitionBy("year", "month").parquet(f"{out}/songplays")

    counts = {
        "songs": songs.count(),
        "artists": artists.count(),
        "users": users.count(),
        "time": time_dim.count(),
        "songplays": songplays.count(),
    }
    log.info("Row counts: %s", counts)
    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Root of raw data (s3a://... or local path)")
    parser.add_argument("--output", required=True, help="Destination of Parquet tables")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = create_spark_session(s3=args.input.startswith("s3") or args.output.startswith("s3"))
    run(spark, args.input, args.output)
    spark.stop()


if __name__ == "__main__":
    main()
