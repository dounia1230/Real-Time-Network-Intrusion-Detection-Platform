"""Kafka -> trois tables Delta Bronze, sans nettoyage des messages sources."""
import argparse
import os

from common import LAKEHOUSE_ROOT, TABLES, bronze_path, create_spark, kafka_reader


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--available-now", action="store_true",
        help="Traiter les événements disponibles puis terminer (même code et checkpoints).",
    )
    args = parser.parse_args()
    max_offsets = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))
    if max_offsets < 1:
        parser.error("MAX_OFFSETS_PER_TRIGGER doit être strictement positif")
    trigger_interval = os.getenv("TRIGGER_INTERVAL", "5 seconds")

    spark = create_spark("soc-bronze")
    queries = []
    try:
        for table, topic in TABLES.items():
            raw = (
                kafka_reader(spark)
                .option("subscribe", topic)
                .option("maxOffsetsPerTrigger", max_offsets)
                .load()
            )
            bronze = raw.selectExpr(
                "CAST(key AS STRING) AS key",
                "CAST(value AS STRING) AS value",
                "topic", "partition", "offset",
                "timestamp AS kafka_timestamp",
                "timestampType AS kafka_timestamp_type",
                "headers",
                "current_timestamp() AS bronze_ingested_at",
            )
            writer = (
                bronze.writeStream.format("delta")
                .queryName(f"bronze_{table}")
                .outputMode("append")
                .option("checkpointLocation", f"{LAKEHOUSE_ROOT}/checkpoints/bronze/{table}")
            )
            if args.available_now:
                writer = writer.trigger(availableNow=True)
            else:
                writer = writer.trigger(processingTime=trigger_interval)
            queries.append(writer.start(bronze_path(table)))
            print(f"Bronze démarré : {topic} -> {bronze_path(table)}", flush=True)

        if args.available_now:
            for query in queries:
                query.awaitTermination()
        else:
            # Une erreur sur n'importe quel topic arrête le job entier.
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
