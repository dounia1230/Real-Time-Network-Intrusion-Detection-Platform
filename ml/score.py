"""Gold feature CDF -> versioned, idempotent predictions using the production registry bundle."""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window, functions as F

from common import LAKEHOUSE_ROOT, create_spark
from gold_pipeline import enable_cdf, exists
from gold_transform import BASE_FEATURES
from inference import infer
from registry import load_production


class ScoringProcessor:
    def __init__(self, spark, root, version, manifest, binary, attack):
        self.spark, self.root, self.version = spark, root, version
        self.manifest, self.binary, self.attack = manifest, binary, attack
        self.started_at = datetime.now(timezone.utc)

    def path(self, name):
        return f"{self.root}/scoring/v{self.version}/{name}"

    def __call__(self, changes, batch_id):
        metrics_path, state_path = self.path("metrics"), self.path("predictions")
        if exists(metrics_path) and self.spark.read.format("delta").load(metrics_path).filter(F.col("batch_id") == batch_id).limit(1).count():
            return
        # A Gold overwrite emits DELETE + INSERT for an unchanged key in one
        # commit. The post-image wins that tie; real standalone DELETEs remain.
        priority = F.when(F.col("_change_type").isin("insert", "update_postimage"), 2).otherwise(1)
        order = Window.partitionBy("flow_id").orderBy(F.col("_commit_version").desc(), priority.desc())
        current = changes.filter(F.col("_change_type") != "update_preimage").withColumn("_rn", F.row_number().over(order)).filter("_rn=1").drop("_rn")
        current = current.withColumn("_input_hash", F.sha2(F.to_json(F.struct(*self.manifest["features"]), {"ignoreNullFields": "false"}), 256)).cache()
        try:
            if current.isEmpty():
                return
            active = current.filter("_change_type != 'delete'")
            if exists(state_path):
                existing = self.spark.read.format("delta").load(state_path).filter("NOT _deleted").select("flow_id", "_input_hash")
                new = active.join(existing, ["flow_id", "_input_hash"], "left_anti")
            else:
                new = active
            source = new.select("flow_id", "event_time", "ingested_at", "source_file", "target_is_attack", "target_attack_type", "_input_hash", "_commit_version")
            classified = infer(self.binary, self.attack, new.drop("target_is_attack", "target_attack_type"),
                               self.manifest["classes"], self.manifest["threshold"]).cache()
            # Spark current_timestamp is fixed before execution. Materialize model
            # outputs before assigning the prediction-ready timestamp.
            classified.count()
            predictions = source.join(classified, "flow_id").withColumns({
                "model_version": F.lit(self.version), "scored_at": F.lit(datetime.now(timezone.utc)),
                "historical_replay": F.col("ingested_at") < F.lit(self.started_at),
                "_source_version": F.col("_commit_version"), "_deleted": F.lit(False),
            }).drop("_commit_version")
            predictions = predictions.withColumn("detection_delay_seconds", F.when(
                F.col("scored_at") >= F.col("ingested_at"), F.col("scored_at").cast("double") - F.col("ingested_at").cast("double")
            )).cache()
            try:
                scored = predictions.count()
                live = predictions.filter("NOT historical_replay").agg(
                    F.count("*").alias("flows"), F.sum("prediction_is_attack").alias("alerts"),
                    F.min("ingested_at").alias("first_ingested_at")
                ).first()
                if not exists(state_path):
                    predictions.limit(0).write.format("delta").save(state_path)
                predictions.createOrReplaceTempView("soc_new_predictions")
                predictions.sparkSession.sql(f"""MERGE INTO delta.`{state_path}` t USING soc_new_predictions s ON t.flow_id=s.flow_id
                    WHEN MATCHED AND s._source_version > t._source_version THEN UPDATE SET *
                    WHEN NOT MATCHED THEN INSERT *""")
                # Advance unchanged source versions and preserve original scored_at:
                # metadata-only updates must not generate duplicate alerts or latency samples.
                current.select("flow_id", F.col("_commit_version").alias("version"),
                               (F.col("_change_type") == "delete").alias("deleted")).createOrReplaceTempView("soc_score_versions")
                current.sparkSession.sql(f"""MERGE INTO delta.`{state_path}` t USING soc_score_versions s ON t.flow_id=s.flow_id
                    WHEN MATCHED AND s.version > t._source_version THEN UPDATE SET t._source_version=s.version,t._deleted=s.deleted""")
                active_count = self.spark.read.format("delta").load(state_path).filter("NOT _deleted").count()
                source_version = current.agg(F.max("_commit_version")).first()[0]
                completed = datetime.now(timezone.utc)
                max_delay = (completed - live.first_ingested_at.replace(tzinfo=timezone.utc)).total_seconds() if live.first_ingested_at else None
                record = [(batch_id, self.version, scored, live.flows, live.alerts or 0, max_delay, active_count, source_version, completed)]
                self.spark.createDataFrame(record, "batch_id long, model_version string, scored long, live_scored long, live_alerts long, max_live_delay_seconds double, active_prediction_count long, source_version long, completed_at timestamp").write.format("delta").mode("append").option(
                    "txnAppId", f"soc-score-v{self.version}"
                ).option("txnVersion", batch_id).save(metrics_path)
                print(json.dumps({"batch_id": batch_id, "model_version": self.version, "scored": scored,
                                  "live_scored": live.flows, "max_live_delay_seconds": max_delay}), flush=True)
            finally:
                predictions.unpersist()
                classified.unpersist()
        finally:
            current.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--prepare-source", action="store_true")
    args = parser.parse_args()
    root = f"{LAKEHOUSE_ROOT}/gold/{os.getenv('GOLD_RUN','default')}"
    spark = create_spark("soc-score")
    query = None
    try:
        source = f"{root}/features"
        if args.prepare_source:
            enable_cdf(spark, source)
            return
        version, manifest, binary, attack = load_production()
        processor = ScoringProcessor(spark, root, version, manifest, binary, attack)
        writer = spark.readStream.format("delta").option("readChangeFeed", "true").load(source).writeStream.foreachBatch(processor).option(
            "checkpointLocation", f"{LAKEHOUSE_ROOT}/checkpoints/scoring/{os.getenv('GOLD_RUN','default')}/v{version}"
        )
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="5 seconds")
        query = writer.start()
        Path("/tmp/scoring-ready").write_text(json.dumps({"model_version": version, "pid": os.getpid()}))
        print(f"Scoring started: models:/soc-intrusion@production, resolved version {version}", flush=True)
        query.awaitTermination()
    finally:
        Path("/tmp/scoring-ready").unlink(missing_ok=True)
        if query and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
