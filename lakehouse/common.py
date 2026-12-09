"""Configuration partagée des jobs Bronze et de leur vérification."""
import os
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


TABLES = {
    "flows": "flows.raw",
    "assets": "soc.public.assets",
    "incidents": "soc.public.incidents",
}
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "kafka:9092")
LAKEHOUSE_ROOT = os.getenv("LAKEHOUSE_ROOT", "/lakehouse").rstrip("/")


def create_spark(app_name):
    # Restricted, job-level access trace. Contains no raw values, salts or passwords.
    directory = Path(LAKEHOUSE_ROOT) / "governance"
    directory.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(directory / "job_access.jsonl", os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "a") as log:
        log.write(json.dumps({"timestamp": datetime.now(timezone.utc).isoformat(),
                              "actor": os.getenv("HOSTNAME", "local"), "job": app_name,
                              "operation": "start_pipeline_job"}) + "\n")
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def kafka_reader(spark, streaming=True):
    reader = spark.readStream if streaming else spark.read
    return (
        reader.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("includeHeaders", "true")
    )


def bronze_path(table):
    return f"{LAKEHOUSE_ROOT}/bronze/{table}"
