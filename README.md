# Spark S3 Data Lake

[![CI](https://github.com/cedricnjam/spark-s3-data-lake/actions/workflows/ci.yml/badge.svg)](https://github.com/cedricnjam/spark-s3-data-lake/actions/workflows/ci.yml)
![PySpark](https://img.shields.io/badge/PySpark-3.5%2B-E25A1C)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A PySpark job that reads raw JSON song metadata and user activity logs, builds a star-schema set of analytics tables and writes them as partitioned Parquet. The same code runs on a local folder or on S3 (for example on an EMR cluster).

## Data Lake Layout

```mermaid
flowchart LR
    RS[raw song_data JSON] --> J[lake_etl.job]
    RE[raw log-data JSON] --> J
    J --> T[transforms.py]
    T --> J
    J --> P1[songs / partitioned by year, artist_id]
    J --> P2[artists]
    J --> P3[users]
    J --> P4[time / partitioned by year, month]
    J --> P5[songplays / partitioned by year, month]
```

| Output table | Content | Partitioning |
|---|---|---|
| `songs` | One row per song | `year`, `artist_id` |
| `artists` | One row per artist | none |
| `users` | One row per user with the level of their latest play | none |
| `time` | Calendar attributes of each play timestamp | `year`, `month` |
| `songplays` | Play events matched to songs | `year`, `month` |

Events are matched to songs on title, artist name and duration (within one second). The original matched on title alone, which could attach a play to the wrong artist's song.

## Project Structure

```
.
├── src/lake_etl/
│   ├── transforms.py    # pure DataFrame functions
│   └── job.py           # I/O, session creation, CLI
├── tests/
├── data/                # sample song and log JSON files
└── docs/emr-cluster-cli.md
```

## How to Run

Requires Python 3.10+ and a Java 17 runtime (needed by Spark).

```bash
pip install -e ".[dev]"
python -m lake_etl.job --input data --output output
```

On AWS, pass `s3a://` paths. Credentials come from the default AWS provider chain (instance profile, environment variables), never from a file in this repository. `docs/emr-cluster-cli.md` keeps the original notes on launching an EMR cluster from the command line; note its placeholders and review costs before creating a cluster.

## Testing

```bash
make test
```

Three transformation tests run a local Spark session on small in-memory data (latest-level logic, play filtering and time attributes, and strict song matching). They passed on the author's Windows workstation (PySpark 4.3, Java 17). A fourth test runs the whole job on the bundled sample data and checks that every table is written. That run did not finish within several minutes on the same Windows machine (no Hadoop `winutils`, many small files), so its result is not claimed here; it is configured to run on Linux in CI and can be run with `make run-local`.

## Changes from the Original Project

- The original script read credentials from `dl.cfg` using an incorrect config API, hard-coded the bucket, and could not run locally. Credentials and paths are now outside the code and the job takes `--input` and `--output`.
- Python UDF for timestamps replaced with built-in Spark functions.
- Stricter song matching, deterministic user level, and separation of transformations from I/O so they can be tested.
- Updated `hadoop-aws` package version for the S3 connector.

## Limitations

- Tables are written with `overwrite`, not incrementally; for production, table formats such as Delta Lake or Apache Iceberg would give atomic, incremental updates. They are not used here.
- `songplay_id` uses `monotonically_increasing_id`, which is unique but not stable across runs.
- The sample data is small, so partitioning choices are illustrative.

## Credits and License

Derived from [san089/Udacity-Data-Engineering-Projects](https://github.com/san089/Udacity-Data-Engineering-Projects) by Sanchit Kumar (MIT License, 2020), based on a Udacity Data Engineering Nanodegree exercise. The original notice is preserved in [LICENSE](LICENSE). Song data is a subset of the [Million Song Dataset](http://millionsongdataset.com/); log data was generated with [Eventsim](https://github.com/Interana/eventsim).

## Maintainer

Cedric Njamen - [github.com/cedricnjam](https://github.com/cedricnjam) - cedric.njamen.pro@gmail.com
