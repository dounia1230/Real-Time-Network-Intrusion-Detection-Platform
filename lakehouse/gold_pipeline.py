"""CDF -> versioned flow state -> reproducible Gold snapshots per micro-batch."""
import json
import hashlib
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window, functions as F

from gold_transform import CONTRACT_PATH, analytics_cube, feature_table


def exists(path):
    return (Path(path) / "_delta_log").is_dir()


def enable_cdf(spark, silver_path):
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{silver_path}`").first()
    if detail.properties.get("delta.enableChangeDataFeed") != "true":
        spark.sql(f"ALTER TABLE delta.`{silver_path}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


class GoldProcessor:
    def __init__(self, spark, root, run, window_seconds):
        if window_seconds < 1:
            raise ValueError("The feature window must be positive")
        if not run or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for char in run):
            raise ValueError("GOLD_RUN must contain only letters, digits, underscores or hyphens")
        self.spark, self.root, self.run, self.window_seconds = spark, root.rstrip("/"), run, window_seconds
        directory = Path(self.path(""))
        directory.mkdir(parents=True, exist_ok=True)
        config = {"version": 1, "feature_window_seconds": window_seconds,
                  "feature_contract_sha256": hashlib.sha256(CONTRACT_PATH.read_bytes()).hexdigest(),
                  "silver_source": f"{self.root}/silver/flows"}
        config_path = directory / "_config.json"
        try:
            with config_path.open("x", encoding="utf-8") as handle:
                json.dump(config, handle, sort_keys=True)
        except FileExistsError:
            if json.loads(config_path.read_text(encoding="utf-8")) != config:
                raise ValueError("Gold configuration changed: choose a new GOLD_RUN and checkpoint")

    def path(self, name):
        return f"{self.root}/gold/{self.run}/{name}"

    def write_snapshot(self, df, name):
        df.write.format("delta").mode("overwrite").save(self.path(name))

    def __call__(self, changes, batch_id):
        marker = self.path("run_metrics")
        if exists(marker) and self.spark.read.format("delta").load(marker).filter(
            F.col("batch_id") == batch_id
        ).limit(1).count():
            return
        changes = changes.cache()
        try:
            if changes.isEmpty():
                return
            current = changes.filter(F.col("_change_type") != "update_preimage")
            order = Window.partitionBy("flow_id").orderBy(F.col("_commit_version").desc())
            current = current.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").drop("_rn")
            current = current.withColumn("_source_version", F.col("_commit_version")).withColumn(
                "_deleted", F.col("_change_type") == "delete"
            ).drop("_change_type", "_commit_version", "_commit_timestamp")
            state_path = self.path("_state/flows")
            if not exists(state_path):
                current.limit(0).write.format("delta").save(state_path)
            current.createOrReplaceTempView("gold_cdf_updates")
            current.sparkSession.sql(f"""
                MERGE INTO delta.`{state_path}` t USING gold_cdf_updates s ON t.flow_id = s.flow_id
                WHEN MATCHED AND s._source_version > t._source_version THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            active = self.spark.read.format("delta").load(state_path).filter("NOT _deleted").drop(
                "_source_version", "_deleted"
            ).cache()
            try:
                cube = analytics_cube(active)
                features = feature_table(active, self.window_seconds)
                # Each replacement is a Delta transaction. A retry rewrites the same
                # deterministic snapshot and completes any partially published batch.
                self.write_snapshot(cube, "cube")
                self.write_snapshot(features, "features")
                flow_count = active.count()
                cube_count = self.spark.read.format("delta").load(self.path("cube")).count()
                eligible = features.filter("ip_aggregates_available").count()
                record = [(batch_id, self.window_seconds, flow_count, cube_count, eligible, datetime.now(timezone.utc))]
                self.spark.createDataFrame(record, """batch_id long, feature_window_seconds int,
                    flow_count long, cube_rows long, real_ip_feature_rows long, completed_at timestamp""").write.format(
                        "delta"
                    ).mode("append").option("txnAppId", f"soc-gold-{self.run}").option("txnVersion", batch_id).save(marker)
                print(json.dumps({"batch_id": batch_id, "window_seconds": self.window_seconds,
                                  "flows": flow_count, "cube_rows": cube_count,
                                  "real_ip_feature_rows": eligible}), flush=True)
            finally:
                active.unpersist()
        finally:
            changes.unpersist()
