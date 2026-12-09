"""Publish coherent, sanitized analytical snapshots to PostgreSQL for the dashboards."""
import argparse
import hashlib
import json
import os
import time
import uuid
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json
from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, create_spark
from common_ml import read_json
from registry import resolve_production


def connect():
    return psycopg2.connect(host="platform-db", dbname="serving", user="pipeline_writer",
                            password=os.environ["SERVING_WRITER_PASSWORD"])


def checkpoint_batch(checkpoint):
    directory = Path(checkpoint)
    def latest(name):
        values = [int(path.name) for path in (directory / name).glob("*") if path.name.isdigit()]
        return max(values) if values else None
    commit, offset = latest("commits"), latest("offsets")
    return commit if commit is not None and commit == offset else None


def publish(spark, force=False):
    run = os.getenv("GOLD_RUN", "default")
    root = f"{LAKEHOUSE_ROOT}/gold/{run}"
    version, manifest = resolve_production()
    score = f"{root}/scoring/v{version}"
    checkpoints = [f"{LAKEHOUSE_ROOT}/checkpoints/gold/{run}", f"{LAKEHOUSE_ROOT}/checkpoints/scoring/{run}/v{version}"]
    observed = [checkpoint_batch(path) for path in checkpoints]
    if any(value is None for value in observed):
        print("Waiting for committed Gold/scoring snapshots.", flush=True)
        return False
    paths = {"cube": f"{root}/cube", "facts": f"{root}/_state/flows", "predictions": f"{score}/predictions",
             "score_metrics": f"{score}/metrics", "quality": f"{LAKEHOUSE_ROOT}/silver/quality_metrics"}
    versions = {key: spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first().version for key, path in paths.items()}
    feature_version = spark.sql(f"DESCRIBE HISTORY delta.`{root}/features` LIMIT 1").first().version
    if observed != [checkpoint_batch(path) for path in checkpoints]:
        print("Publication postponed: a source batch changed while pinning snapshots.", flush=True)
        return False
    fingerprint = hashlib.sha256(json.dumps({**versions, "model_version": version, "serving_contract": 2}, sort_keys=True).encode()).hexdigest()
    connection = connect()
    with connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE IF NOT EXISTS analytics.publication_state (id INT PRIMARY KEY, fingerprint TEXT, model_version TEXT, published_at TIMESTAMPTZ, source_versions JSONB)")
        cursor.execute("SELECT fingerprint FROM analytics.publication_state WHERE id=1")
        previous = cursor.fetchone()
        unchanged = bool(previous and previous[0] == fingerprint and not force)
    if unchanged:
        connection.close()
        return True
    data = {key: spark.read.format("delta").option("versionAsOf", versions[key]).load(path) for key, path in paths.items()}
    latest_score = data["score_metrics"].orderBy(F.col("batch_id").desc()).first()
    if latest_score.source_version < feature_version:
        connection.close()
        print("Waiting for scoring to catch up with the feature version.", flush=True)
        return False
    facts = data["facts"].filter("NOT _deleted").select(
        "flow_id", "event_time", "source_file", "asset_id", "asset_hostname", "asset_criticality", "asset_match_status",
        "protocol", "dst_port", "src_subnet", "src_ip_synthetic", "totlen_fwd_pkts", "totlen_bwd_pkts", "tot_fwd_pkts", "tot_bwd_pkts"
    )
    predictions = data["predictions"].filter("NOT _deleted").drop("event_time", "source_file", "_deleted", "_source_version", "_input_hash")
    joined = facts.join(predictions, "flow_id").withColumns({
        "risk_score": F.when(F.col("prediction_is_attack") == 1, F.col("attack_probability") * F.coalesce(F.col("asset_criticality"), F.lit(1)) * 25).otherwise(0.0),
        "risk_criticality_assumed": F.col("asset_criticality").isNull(),
        "false_positive": (F.col("prediction_is_attack") == 1) & (F.col("target_is_attack") == 0),
        "minute": F.date_trunc("minute", "event_time"),
        "dataset_kind": F.when(F.col("source_file").startswith("demo-live-"), "simulated_live").otherwise("labelled_capture"),
    })
    partitions = []
    for name in ("train", "validation", "test"):
        path = f"{LAKEHOUSE_ROOT}/ml/candidates/{manifest['candidate']}/data/{name}"
        partitions.append(spark.read.format("delta").load(path).select("flow_id").withColumn("evaluation_partition", F.lit(name)))
    membership = partitions[0].unionByName(partitions[1]).unionByName(partitions[2])
    joined = joined.join(membership, "flow_id", "left").withColumn(
        "evaluation_partition", F.when(F.col("dataset_kind") == "simulated_live", "simulation").otherwise(
            F.coalesce(F.col("evaluation_partition"), F.lit("not_in_evaluation"))
        )
    ).cache()
    try:
        alerts = joined.filter("prediction_is_attack=1")
        per_minute = joined.groupBy("minute", "dataset_kind").agg(
            F.count("*").alias("flow_count"), F.sum("prediction_is_attack").alias("alert_count"),
            F.sum("risk_score").alias("risk_score"), F.sum(F.col("false_positive").cast("long")).alias("false_positives"),
            F.sum((F.col("target_is_attack") == 0).cast("long")).alias("labelled_benign"),
        )
        risks = alerts.groupBy("asset_id", "asset_hostname", "asset_criticality", "asset_match_status").agg(
            F.count("*").alias("alert_count"), F.sum("risk_score").alias("risk_score"),
            F.max("attack_probability").alias("max_attack_probability")
        )
        types = alerts.groupBy("prediction_attack_type").agg(F.count("*").alias("alert_count"))
        expanded = joined.withColumn("time", F.explode(F.array(*[
            F.struct(F.lit(grain).alias("grain"), F.date_trunc(grain, "event_time").alias("bucket"))
            for grain in ("minute", "hour", "day")
        ])))
        business_cube = expanded.groupBy(F.col("time.grain").alias("time_grain"), F.col("time.bucket").alias("bucket_start"),
            "protocol", "dst_port", "src_subnet", "src_ip_synthetic", "asset_id", "asset_criticality", "prediction_attack_type").agg(
            F.count("*").alias("flow_count"), F.sum(F.col("totlen_fwd_pkts") + F.col("totlen_bwd_pkts")).alias("byte_count"),
            F.sum(F.col("tot_fwd_pkts") + F.col("tot_bwd_pkts")).alias("packet_count"),
            F.sum("prediction_is_attack").alias("alert_count"), F.sum("risk_score").alias("risk_score"))
        quality = data["quality"].groupBy("table_name").agg(
            F.sum("received").alias("received"), F.sum("valid").alias("valid"), F.sum("rejected").alias("rejected")
        ).withColumn("success_rate", F.col("valid") / F.col("received"))
        report = manifest["evaluation"]
        matrix = report["test_binary"]["confusion_matrix"]
        fp = sum(row["count"] for row in matrix if row["truth"] == "0" and row["prediction"] == "1")
        negatives = sum(row["count"] for row in matrix if row["truth"] == "0")
        summary = spark.createDataFrame([(version, report["test_binary"]["macro_f1_supported"],
                                          report["test_type"]["macro_f1_supported"], report["test_type"]["macro_f1_all_labels"],
                                          fp / negatives if negatives else None, ", ".join(report["test_classes_present"]), report["test_binary"]["count"])],
                                         "model_version string, binary_macro_f1 double, type_macro_f1_supported double, type_macro_f1_all_labels double, test_false_positive_rate double, tested_classes string, test_count long")
        class_rows = [(version, label, value["support"], value["precision"], value["recall"], value["f1"], value["evaluated"])
                      for label, value in report["test_type"]["per_class"].items()]
        per_class = spark.createDataFrame(class_rows, "model_version string, attack_type string, support long, precision double, recall double, f1 double, evaluated boolean")
        frames = {"gold_cube": data["cube"], "business_cube": business_cube, "predictions": joined, "alerts_per_minute": per_minute,
                  "asset_risk": risks, "attack_types": types, "quality_metrics": quality,
                  "model_summary": summary, "model_per_class": per_class, "scoring_metrics": data["score_metrics"]}
        # Persist the business-facing Gold tables including predictions, alerts and
        # criticity-weighted risk. PostgreSQL publication itself is one transaction.
        joined.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{root}/predictions")
        alerts.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{root}/alerts")
        business_cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{root}/business_cube")
        generation = uuid.uuid4().hex[:12]
        properties = {"user": "pipeline_writer", "password": os.environ["SERVING_WRITER_PASSWORD"],
                      "driver": "org.postgresql.Driver", "batchsize": "1000"}
        tables = {}
        for name, frame in frames.items():
            staging = f"stage_{generation}_{name}"
            frame.write.jdbc("jdbc:postgresql://platform-db:5432/serving", f"analytics.{staging}", "overwrite", properties)
            tables[name] = staging
        with connection, connection.cursor() as cursor:
            for name, staging in tables.items():
                cursor.execute("SELECT to_regclass(%s)", (f"analytics.{name}",))
                if cursor.fetchone()[0]:
                    cursor.execute(sql.SQL("DROP TABLE analytics.{}").format(sql.Identifier(name)))
                cursor.execute(sql.SQL("ALTER TABLE analytics.{} RENAME TO {}").format(sql.Identifier(staging), sql.Identifier(name)))
            cursor.execute("INSERT INTO analytics.publication_state VALUES (1,%s,%s,now(),%s) ON CONFLICT (id) DO UPDATE SET fingerprint=EXCLUDED.fingerprint,model_version=EXCLUDED.model_version,published_at=EXCLUDED.published_at,source_versions=EXCLUDED.source_versions", (fingerprint, version, Json(versions)))
            cursor.execute("INSERT INTO governance.access_log (event_id,actor,operation,resources,details) VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                           (fingerprint, "serving-publisher", "READ_GOLD_PUBLISH_SANITIZED", Json(list(paths.values())), Json({"model_version": version})))
        print(json.dumps({"published_model_version": version, "flow_predictions": joined.count(), "tables": list(tables)}), flush=True)
        return True
    finally:
        joined.unpersist()
        connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    spark = create_spark("soc-publish")
    try:
        while True:
            try:
                ready = publish(spark)
                if args.once:
                    if not ready:
                        raise RuntimeError("Gold/scoring publication is not complete")
                    break
            except Exception as error:
                if args.once:
                    raise
                # Do not print connection URIs or source values in persistent logs.
                print(f"Publication waiting: {type(error).__name__}; run --once for the diagnostic traceback.", flush=True)
            time.sleep(15)
    finally:
        spark.stop()
