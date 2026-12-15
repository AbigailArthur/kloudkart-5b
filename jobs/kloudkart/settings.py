"""Where things are, and the Spark session every job uses. Connection details
come from the environment (.env through docker-compose.yml); nothing secret is
written here."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")


def spark_session(name: str) -> SparkSession:
    return (SparkSession.builder.appName(name)
            .master(os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.sql.session.timeZone", "UTC")
            # a few thousand rows per batch: 200 shuffle partitions would be 200 tiny tasks
            .config("spark.sql.shuffle.partitions", os.environ.get("KK_SHUFFLE_PARTITIONS", "4"))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())
