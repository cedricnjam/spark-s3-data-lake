import os
import sys

# Make Spark workers use the same interpreter as the test run (avoids picking a different `python`).
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("SHUFFLE_PARTITIONS", "4")
