"""Bronze -> Silver, quarantaine et métriques qualité avec checkpoints Delta."""
import argparse
import os
from functools import reduce

from common import LAKEHOUSE_ROOT, TABLES, bronze_path, create_spark
from silver_pipeline import SilverProcessor, exists
from silver_transform import get_salt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    salt = get_salt()
    for table in TABLES:
        if not exists(bronze_path(table)):
            raise SystemExit(f"Bronze absent pour {table} : lancer start-bronze.ps1 et attendre le premier micro-batch.")
    spark = create_spark("soc-silver")
    query = None
    try:
        processor = SilverProcessor(spark, LAKEHOUSE_ROOT, salt)
        streams = [spark.readStream.format("delta").option("skipChangeCommits", "true").option("maxFilesPerTrigger", 10).load(bronze_path(table))
                   for table in TABLES]
        source = reduce(lambda left, right: left.unionByName(right), streams)
        writer = source.writeStream.queryName("soc_silver").foreachBatch(processor).option(
            "checkpointLocation", f"{LAKEHOUSE_ROOT}/checkpoints/silver"
        )
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(
            processingTime=os.getenv("SILVER_TRIGGER_INTERVAL", "10 seconds")
        )
        query = writer.start()
        print("Silver démarré : CDC, flux, quarantaine et métriques qualité.", flush=True)
        query.awaitTermination()
    finally:
        if query and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
