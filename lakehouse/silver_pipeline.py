"""Un micro-batch sérialisé pour le CDC, les flux et leurs sorties idempotentes."""
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window, functions as F

from common import TABLES
from silver_quality import QualityValidator
from silver_transform import (ASSET_FIELDS, FLAGS, ORIGIN, enrich_flows, lock_salt,
                              normalize_cdc, normalize_flows)


def exists(path):
    return (Path(path) / "_delta_log").is_dir()


def ensure_table(df, path):
    if not exists(path):
        df.limit(0).write.format("delta").mode("errorifexists").save(path)


def merge(df, path, key, update_condition=None):
    ensure_table(df, path)
    df.createOrReplaceTempView("silver_merge_source")
    update = f"WHEN MATCHED AND {update_condition} THEN UPDATE SET *" if update_condition else ""
    df.sparkSession.sql(f"""
        MERGE INTO delta.`{path}` t USING silver_merge_source s ON t.`{key}` = s.`{key}`
        {update}
        WHEN NOT MATCHED THEN INSERT *
    """)


def latest(df, key):
    window = Window.partitionBy(key).orderBy(F.col("offset").desc(), F.col("partition").desc())
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


class SilverProcessor:
    def __init__(self, spark, root, salt):
        self.spark = spark
        self.root = root.rstrip("/")
        self.salt = salt
        lock_salt(root, salt)
        self.quality = QualityValidator()

    def path(self, table):
        return f"{self.root}/silver/{table}"

    def __call__(self, batch, batch_id):
        metrics_path = self.path("quality_metrics")
        # Les métriques sont écrites en dernier, en une seule transaction Delta.
        if exists(metrics_path) and self.spark.read.format("delta").load(metrics_path).filter(
            F.col("batch_id") == batch_id
        ).limit(1).count():
            return
        batch = batch.cache()
        metrics = []
        try:
            if batch.isEmpty():
                return
            asset_changes = False
            for table in ("assets", "incidents", "flows"):
                source = batch.filter(F.col("topic") == TABLES[table])
                if exists(self.path(table)) and source.isEmpty():
                    metrics.append((batch_id, table, 0, 0, 0, None, "[]", datetime.now(timezone.utc)))
                    continue
                normalized = normalize_flows(source, self.salt) if table == "flows" else normalize_cdc(source, table, self.salt)
                checked = self.quality.annotate(normalized, table).cache()
                try:
                    counts = checked.agg(
                        F.count("*").alias("received"),
                        F.sum(F.when(F.size("rejection_reasons") == 0, 1).otherwise(0)).alias("valid"),
                    ).first()
                    received, valid = counts.received, counts.valid or 0
                    report = self.quality.validate(checked, table) if received else "[]"
                    good = checked.filter(F.size("rejection_reasons") == 0)
                    if table == "flows":
                        clean = good.drop(*FLAGS, "rejection_reasons")
                        # Provenance déterministe à l'intérieur du micro-batch.
                        window = Window.partitionBy("flow_id").orderBy("topic", "partition", "offset")
                        clean = clean.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
                        clean = enrich_flows(clean, self.spark.read.format("delta").load(self.path("assets")))
                        merge(clean, self.path("flows"), "flow_id")
                    else:
                        clean = latest(good.drop("cdc_valid", "rejection_reasons"),
                                       "asset_id" if table == "assets" else "incident_id")
                        merge(clean, self.path(table), "asset_id" if table == "assets" else "incident_id",
                              "s.offset > t.offset")
                        if table == "assets":
                            asset_changes = valid > 0

                    # La quarantaine ne recopie pas le JSON brut sensible : la provenance
                    # permet de retrouver l'original dans Bronze avec les droits adaptés.
                    audit = checked.select(
                        *ORIGIN, (F.col("flow_id") if table == "flows" else F.lit(None).cast("string")).alias("flow_id"),
                        F.lit(table).alias("table_name"), "rejection_reasons",
                        (F.size("rejection_reasons") == 0).alias("is_valid"),
                    )
                    merge(audit, self.path("quality_events"), "event_id")
                    merge(audit.filter(~F.col("is_valid")), self.path("quarantine"), "event_id")
                    metrics.append((batch_id, table, received, valid, received - valid,
                                    valid / received if received else None, report, datetime.now(timezone.utc)))
                finally:
                    checked.unpersist()

            if asset_changes:
                # Mise à jour des flux déjà présents, y compris après changement d'IP
                # ou suppression d'un actif. Le driver n'exécute qu'un batch à la fois.
                flows = self.spark.read.format("delta").load(self.path("flows"))
                refreshed = enrich_flows(flows, self.spark.read.format("delta").load(self.path("assets")))
                condition = " OR ".join(f"NOT (s.`{name}` <=> t.`{name}`)" for name in ASSET_FIELDS)
                merge(refreshed, self.path("flows"), "flow_id", condition)

            self.spark.createDataFrame(metrics, """
                batch_id long, table_name string, received long, valid long, rejected long,
                success_rate double, gx_report string, checked_at timestamp
            """).write.format("delta").mode("append").option("txnAppId", "soc-silver-v1").option(
                "txnVersion", batch_id
            ).save(metrics_path)
            print(json.dumps({"batch_id": batch_id, "quality": [
                {"table": row[1], "received": row[2], "valid": row[3], "rejected": row[4], "success_rate": row[5]}
                for row in metrics
            ]}), flush=True)
        finally:
            batch.unpersist()
