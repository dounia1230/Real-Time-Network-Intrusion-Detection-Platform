"""Compare independent Kafka rebuilds with 5-minute and 1-minute features."""
import argparse
import json

from pyspark.sql import functions as F

from common import TABLES, create_spark
from gold_transform import BASE_FEATURES, IP_FEATURES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-root", required=True)
    parser.add_argument("--replayed-root", required=True)
    args = parser.parse_args()
    spark = create_spark("compare-gold-replay")
    try:
        replayed_events = 0
        for table in TABLES:
            columns = ["topic", "partition", "offset", "key", "value"]
            first = spark.read.format("delta").load(f"{args.baseline_root}/bronze/{table}").select(*columns)
            second = spark.read.format("delta").load(f"{args.replayed_root}/bronze/{table}").select(*columns)
            if first.exceptAll(second).count() or second.exceptAll(first).count():
                raise RuntimeError(f"Kafka journal changed between the two replays: {table}")
            if first.groupBy("topic", "partition").agg(F.min("offset").alias("first_offset")).filter(
                "first_offset != 0"
            ).count():
                raise RuntimeError(f"Replay did not cover offset zero: {table}")
            replayed_events += first.count()
        read = lambda root, name: spark.read.format("delta").load(f"{root}/gold/default/{name}")
        before = read(args.baseline_root, "features").cache()
        after = read(args.replayed_root, "features").cache()
        try:
            columns = ["flow_id", *BASE_FEATURES, "target_is_attack", "target_attack_type", "ip_aggregates_available"]
            errors = before.select(*columns).exceptAll(after.select(*columns)).count()
            errors += after.select(*columns).exceptAll(before.select(*columns)).count()
            if errors:
                raise RuntimeError("Kafka rebuilds have different input flows, base features or targets")
            first_cube, second_cube = read(args.baseline_root, "cube"), read(args.replayed_root, "cube")
            if first_cube.exceptAll(second_cube).count() or second_cube.exceptAll(first_cube).count():
                raise RuntimeError("Analytics cube changed when only the feature window changed")
            if before.filter("feature_window_seconds != 300").count() or after.filter("feature_window_seconds != 60").count():
                raise RuntimeError("Replay demonstration requires 300s -> 60s")
            joined = before.alias("a").join(after.alias("b"), "flow_id").filter("a.ip_aggregates_available")
            invalid, different = F.lit(False), F.lit(False)
            for name in IP_FEATURES:
                invalid = invalid | (F.col(f"b.{name}") > F.col(f"a.{name}"))
                different = different | (F.col(f"a.{name}") != F.col(f"b.{name}"))
            if joined.filter(invalid).count():
                raise RuntimeError("A shorter prior window unexpectedly increased a count")
            changed = joined.filter(different).count()
            if not changed:
                raise RuntimeError("No numeric window change: load the bounded real-IP sample before the demo")
            report = {"before_window_seconds": 300, "after_window_seconds": 60,
                      "replayed_kafka_events_per_run": replayed_events,
                      "flows": before.count(), "real_ip_rows": joined.count(),
                      "rows_with_changed_ip_features": changed, "cube_unchanged": True}
            print(json.dumps(report), flush=True)
            joined.filter(different).select(
                "flow_id", F.col("a.prior_connections").alias("connections_5m"),
                F.col("b.prior_connections").alias("connections_1m"),
                F.col("a.prior_distinct_dst_ports").alias("ports_5m"),
                F.col("b.prior_distinct_dst_ports").alias("ports_1m"),
            ).show(5, truncate=False)
            print("OK: Kafka replay changed causal features while preserving inputs and analytics.", flush=True)
        finally:
            before.unpersist()
            after.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
