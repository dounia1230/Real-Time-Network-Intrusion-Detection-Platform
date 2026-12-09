"""Comparer chaque événement Kafka à Bronze (exécuter une fois le flux rattrapé)."""
import json

from pyspark.sql import functions as F

from common import TABLES, bronze_path, create_spark, kafka_reader


def main():
    spark = create_spark("soc-check-bronze")
    failures = []
    # Le producteur et les écritures SOC doivent être au repos pendant ce contrôle.
    # Les coordonnées Kafka identifient un événement, même lors d'un rejeu du CSV.
    columns = ["topic", "partition", "offset", "key", "value"]
    try:
        for table, topic in TABLES.items():
            expected = (
                kafka_reader(spark, streaming=False)
                .option("subscribe", topic)
                .option("endingOffsets", "latest")
                .load()
                .selectExpr("topic", "partition", "offset", "CAST(key AS STRING) AS key",
                            "CAST(value AS STRING) AS value")
                .cache()
            )
            actual = spark.read.format("delta").load(bronze_path(table)).cache()
            try:
                expected_count = expected.count()
                actual_count = actual.count()
                missing = expected.exceptAll(actual.select(*columns)).count()
                extra = actual.select(*columns).exceptAll(expected).count()
                duplicates = (
                    actual.groupBy("topic", "partition", "offset").count()
                    .filter(F.col("count") > 1).count()
                )
                invalid_metadata = actual.filter(
                    F.col("bronze_ingested_at").isNull() | F.col("kafka_timestamp").isNull()
                ).count()
                result = {
                    "topic": topic, "kafka": expected_count, "bronze": actual_count,
                    "missing": missing, "extra": extra, "duplicate_offsets": duplicates,
                    "invalid_metadata": invalid_metadata,
                }
                print(json.dumps(result), flush=True)
                if missing or extra or duplicates or invalid_metadata:
                    failures.append(topic)
            finally:
                expected.unpersist()
                actual.unpersist()
    finally:
        spark.stop()
    if failures:
        raise SystemExit(f"ÉCHEC Bronze : {', '.join(failures)}")
    print("OK : événements Kafka et Bronze identiques, aucun offset dupliqué.", flush=True)


if __name__ == "__main__":
    main()
