"""Spark plumbing shared by every Spark job: configuration and the Spark session.

Database access lives in database.py, which does not need Spark, so the schema
and reset scripts run with plain python3.

Paths and other shared settings live in settings.py. All tunables are read from
the container environment, which docker-compose.yml fills from .env. Nothing
here holds a credential.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

# Matches the container's CPU quota (SPARK_CPUS in .env). local[*] would use
# every host core the JVM can see (8 threads on the test machine) and
# oversubscribe the 2-CPU quota.
SPARK_CPUS = int(os.environ.get("SPARK_CPUS", "2"))

# Few, small micro-batches: one shuffle partition per core avoids the default 200
# near-empty tasks per aggregation.
SHUFFLE_PARTITIONS = SPARK_CPUS


def build_spark_session(app_name: str) -> SparkSession:
    """Create a local Spark session sized to the container and pinned to UTC."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{SPARK_CPUS}]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
