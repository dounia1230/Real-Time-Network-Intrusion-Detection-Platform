"""Silver change feed -> Gold analytics and ML features, using one streaming path."""
import argparse
import os

from common import LAKEHOUSE_ROOT, create_spark
from gold_pipeline import GoldProcessor, enable_cdf, exists
from gold_transform import register_gold_views


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--prepare-source", action="store_true", help="Enable CDF while the Silver writer is stopped")
    parser.add_argument("--window-seconds", type=int, default=int(os.getenv("FEATURE_WINDOW_SECONDS", "300")))
    args = parser.parse_args()
    if args.window_seconds < 1:
        parser.error("--window-seconds must be positive")
    source = f"{LAKEHOUSE_ROOT}/silver/flows"
    if not exists(source):
        raise SystemExit("Silver flows are not ready: run start-silver.ps1 first")
    spark = create_spark("soc-gold")
    query = None
    try:
        if args.prepare_source:
            enable_cdf(spark, source)
            print("Silver CDF enabled.", flush=True)
            return
        properties = spark.sql(f"DESCRIBE DETAIL delta.`{source}`").first().properties
        if properties.get("delta.enableChangeDataFeed") != "true":
            raise SystemExit("Enable CDF first with gold.py --prepare-source while Silver is stopped")
        run = os.getenv("GOLD_RUN", "default")
        processor = GoldProcessor(spark, LAKEHOUSE_ROOT, run, args.window_seconds)
        changes = spark.readStream.format("delta").option("readChangeFeed", "true").option(
            "maxFilesPerTrigger", 10
        ).load(source)
        writer = changes.writeStream.queryName(f"gold_{run}").foreachBatch(processor).option(
            "checkpointLocation", f"{LAKEHOUSE_ROOT}/checkpoints/gold/{run}"
        )
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(
            processingTime=os.getenv("GOLD_TRIGGER_INTERVAL", "15 seconds")
        )
        query = writer.start()
        print(f"Gold started: run={run}, prior window={args.window_seconds}s", flush=True)
        query.awaitTermination()
        if args.available_now and exists(processor.path("cube")):
            register_gold_views(spark, LAKEHOUSE_ROOT, run)
            spark.sql("SELECT time_grain, SUM(flow_count) AS flows FROM gold_cube GROUP BY time_grain").show()
    finally:
        if query and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
