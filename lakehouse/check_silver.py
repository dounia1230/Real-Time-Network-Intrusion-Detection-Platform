"""Contrôles de couverture, déduplication, qualité et état courant de Silver."""
import json
from pathlib import Path

from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, TABLES, bronze_path, create_spark
from silver_transform import FLOW_COLUMNS


def verify(spark, root=LAKEHOUSE_ROOT):
    read = lambda name: spark.read.format("delta").load(f"{root}/silver/{name}")
    audit, quarantine, flows = [read(name).cache() for name in ("quality_events", "quarantine", "flows")]
    failures = []

    def check(name, count):
        print(json.dumps({"check": name, "errors": count}), flush=True)
        if count:
            failures.append(name)

    try:
        origins = None
        for table in TABLES:
            df = spark.read.format("delta").load(f"{root}/bronze/{table}").select("topic", "partition", "offset")
            origins = df if origins is None else origins.unionByName(df)
        actual = audit.select("topic", "partition", "offset")
        ledger_path = f"{root}/governance/expired_origins"
        expired = spark.read.format("delta").load(ledger_path) if Path(ledger_path, "_delta_log").exists() else None
        if expired is not None:
            origins = origins.unionByName(expired.select("topic", "partition", "offset")).distinct()
        check("bronze_events_missing_in_audit", origins.exceptAll(actual).count())
        check("audit_events_not_in_bronze", actual.exceptAll(origins).count())
        check("duplicate_audit_events", audit.groupBy("event_id").count().filter("count > 1").count())
        rejected = audit.filter(~F.col("is_valid")).select("event_id", "rejection_reasons")
        actual_rejected = quarantine.select("event_id", "rejection_reasons")
        check("missing_or_changed_quarantine", rejected.exceptAll(actual_rejected).count())
        check("extra_quarantine", actual_rejected.exceptAll(rejected).count())
        expected_ids = audit.filter("table_name = 'flows' AND is_valid").select("flow_id").distinct()
        check("missing_valid_flows", expected_ids.exceptAll(flows.select("flow_id")).count())
        check("extra_or_duplicate_flows", flows.select("flow_id").exceptAll(expected_ids).count())

        bad_numbers = F.lit(False)
        for spec in FLOW_COLUMNS:
            column = F.col(spec["column"])
            bad = F.isnan(column) | (F.abs(column) == float("inf")) | (column < 0)
            if not spec["nullable_sentinel"]:
                bad = column.isNull() | bad
            bad_numbers = bad_numbers | F.coalesce(bad, F.lit(False))
        check("invalid_numeric_features", flows.filter(bad_numbers).count())
        check("invalid_ports_protocol", flows.filter(
            ~F.col("dst_port").between(0, 65535) | ~F.col("protocol").isin(0, 6, 17)
            | F.col("dst_port").isNull() | F.col("protocol").isNull()
        ).count())
        check("invalid_source_hash", flows.filter(
            F.col("src_ip_hash").isNull() | ~F.col("src_ip_hash").rlike("^[0-9a-f]{64}$")
        ).count())
        check("invalid_destination_hash", flows.filter(
            F.col("dst_ip_hash").isNotNull() & ~F.col("dst_ip_hash").rlike("^[0-9a-f]{64}$")
        ).count())
        for table, key in (("assets", "asset_id"), ("incidents", "incident_id")):
            state = read(table)
            raw = spark.read.format("delta").load(f"{root}/bronze/{table}")
            valid = audit.filter((F.col("table_name") == table) & F.col("is_valid")).select("event_id")
            raw = raw.withColumn("event_id", F.sha2(F.to_json(F.struct("topic", "partition", "offset")), 256))
            primary = F.coalesce(F.get_json_object("value", f"$.after.{key}"),
                                 F.get_json_object("value", f"$.before.{key}"),
                                 F.get_json_object("key", f"$.{key}")).cast("int")
            latest = raw.join(valid, "event_id").select(primary.alias(key), "offset").groupBy(key).agg(
                F.max("offset").alias("offset")
            )
            if expired is not None:
                retained = expired.filter(F.col("table_name") == table).withColumn(
                    "event_id", F.sha2(F.to_json(F.struct("topic", "partition", "offset")), 256)).join(valid, "event_id")
                latest = latest.unionByName(retained.select(
                    F.col("entity_id").alias(key), "offset")).groupBy(key).agg(F.max("offset").alias("offset"))
            check(f"{table}_missing_current_state", latest.exceptAll(state.select(key, "offset")).count())
            check(f"{table}_extra_current_state", state.select(key, "offset").exceptAll(latest).count())
            forbidden = {"ip", "src_ip", "dst_ip", "owner_name", "analyst", "value", "key"}
            check(f"{table}_raw_personal_columns", len(forbidden.intersection(state.columns)))

        assets = read("assets").filter(~F.col("is_deleted")).alias("a")
        joined = flows.alias("f").join(assets, F.col("f.dst_ip_hash") == F.col("a.ip_hash"), "left")
        mismatch = ~(F.col("f.asset_id").eqNullSafe(F.col("a.asset_id"))) | ~(
            F.col("f.asset_criticality").eqNullSafe(F.col("a.criticality"))
        )
        check("stale_asset_enrichment", joined.filter(mismatch).count())
        check("flows_raw_personal_columns", len({"ip", "src_ip", "dst_ip", "Src IP", "Dst IP", "value", "key"}.intersection(flows.columns)))

        summary = audit.groupBy("table_name").agg(
            F.count("*").alias("received"), F.sum(F.col("is_valid").cast("long")).alias("valid")
        ).withColumn("rejected", F.col("received") - F.col("valid"))
        metrics = read("quality_metrics").groupBy("table_name").agg(
            F.sum("received").alias("received"), F.sum("valid").alias("valid"), F.sum("rejected").alias("rejected")
        )
        check("quality_metrics_mismatch", summary.exceptAll(metrics.filter("received > 0")).count()
              + metrics.filter("received > 0").exceptAll(summary).count())
        for row in summary.collect():
            print(json.dumps({**row.asDict(), "success_rate": row.valid / row.received}), flush=True)
        print(json.dumps({"silver_unique_flows": flows.count(), "quarantine_events": quarantine.count()}), flush=True)
        reasons = quarantine.select(F.explode("rejection_reasons").alias("reason")).groupBy("reason").count()
        print(json.dumps({"quarantine_reasons": [row.asDict() for row in reasons.collect()]}), flush=True)
    finally:
        for df in (audit, quarantine, flows):
            df.unpersist()
    if failures:
        raise RuntimeError(f"ÉCHEC Silver : {', '.join(failures)}")
    print("OK : couverture Bronze, qualité, déduplication et état courant vérifiés.", flush=True)


if __name__ == "__main__":
    spark = create_spark("check-silver")
    try:
        verify(spark)
    finally:
        spark.stop()
