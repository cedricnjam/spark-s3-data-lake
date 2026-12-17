import pytest

pytest.importorskip("pyspark")
from pathlib import Path  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402

from lake_etl.job import run  # noqa: E402

DATA = Path(__file__).resolve().parents[1] / "data"


def test_end_to_end_local(tmp_path):
    spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    try:
        counts = run(spark, DATA.as_posix(), (tmp_path / "out").as_posix())
    finally:
        spark.stop()
    assert counts["songs"] > 0 and counts["users"] > 0 and counts["songplays"] > 0
    assert (tmp_path / "out" / "songplays").exists()
