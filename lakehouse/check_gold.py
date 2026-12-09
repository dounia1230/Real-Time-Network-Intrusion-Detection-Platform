"""Validate Gold coverage, conservation, feature separation and publication markers."""
import json
import os
from pathlib import Path

from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, create_spark
from gold_transform import BASE_FEATURES, IP_FEATURES, model_inputs, register_gold_views


def verify(spark, root=LAKEHOUSE_ROOT, run="default"):
    directory = f"{root}/gold/{run}"
    config = json.loads(Path(f"{directory}/_config.json").read_text(encoding="utf-8"))
    silver = spark.read.format("delta").load(f"{root}/silver/flows").cache()
    features = spark.read.format("delta").load(f"{directory}/features").cache()
    cube = spark.read.format("delta").load(f"{directory}/cube").cache()
    state = spark.read.format("delta").load(f"{directory}/_state/flows").filter("NOT _deleted")
    failures = []

    def check(name, errors):
        print(json.dumps({"check": name, "errors": errors}), flush=True)
        if errors:
            failures.append(name)

    try:
        ids = silver.select("flow_id")
        check("missing_features", ids.exceptAll(features.select("flow_id")).count())
        check("extra_or_duplicate_features", features.select("flow_id").exceptAll(ids).count())
        check("missing_or_changed_state", silver.exceptAll(state.select(*silver.columns)).count())
        check("extra_state", state.select(*silver.columns).exceptAll(silver).count())
        check("duplicate_cube_keys", cube.groupBy("cube_id").count().filter("count > 1").count())
        assets = spark.read.format("delta").load(f"{root}/silver/assets").filter("NOT is_deleted").alias("a")
        groups = cube.filter("asset_id IS NOT NULL").alias("c").join(
            assets, F.col("c.asset_id") == F.col("a.asset_id"), "left"
        )
        check("stale_cube_asset_criticality", groups.filter(
            F.col("a.asset_id").isNull() | ~F.col("c.asset_criticality").eqNullSafe(F.col("a.criticality"))
        ).count())
        totals = silver.agg(F.count("*").alias("flows"),
                            F.sum(F.col("totlen_fwd_pkts") + F.col("totlen_bwd_pkts")).alias("bytes"),
                            F.sum(F.col("tot_fwd_pkts") + F.col("tot_bwd_pkts")).alias("packets"),
                            F.sum((F.col("label") != "Benign").cast("long")).alias("attacks")).first()
        for grain in ("minute", "hour", "day"):
            actual = cube.filter(F.col("time_grain") == grain).agg(
                F.sum("flow_count").alias("flows"), F.sum("byte_count").alias("bytes"),
                F.sum("packet_count").alias("packets"), F.sum("labelled_attack_count").alias("attacks")
            ).first()
            check(f"{grain}_conservation", sum((actual[name] or 0) != (totals[name] or 0)
                                               for name in ("flows", "bytes", "packets", "attacks")))
        check("unexpected_cube_grains", cube.filter(~F.col("time_grain").isin("minute", "hour", "day")).count())
        actual_base = features.select("flow_id", *BASE_FEATURES, "target_is_attack", "target_attack_type")
        expected_base = silver.select("flow_id", *BASE_FEATURES,
                                      (F.col("label") != "Benign").cast("int").alias("target_is_attack"),
                                      F.col("label").alias("target_attack_type"))
        check("changed_base_features_or_targets", expected_base.exceptAll(actual_base).count()
              + actual_base.exceptAll(expected_base).count())
        eligibility = silver.select("flow_id", F.coalesce(
            (F.col("src_ip_synthetic") == False) & F.col("src_ip_hash").isNotNull(), F.lit(False)
        ).alias("expected_eligible"))
        check("incorrect_ip_eligibility", features.join(eligibility, "flow_id").filter(
            ~F.col("ip_aggregates_available").eqNullSafe(F.col("expected_eligible"))
        ).count())
        any_present, invalid_real = F.lit(False), F.lit(False)
        for name in IP_FEATURES:
            any_present = any_present | F.col(name).isNotNull()
            invalid_real = invalid_real | F.col(name).isNull() | (F.col(name) < 0)
        invalid_real = invalid_real | (F.col("prior_distinct_dst_ports") > F.col("prior_connections")) | (
            F.col("prior_suspected_failures") > F.col("prior_connections")
        )
        check("synthetic_or_unknown_ip_leakage", features.filter(~F.col("ip_aggregates_available") & any_present).count())
        check("invalid_real_ip_aggregates", features.filter(F.col("ip_aggregates_available") & invalid_real).count())
        check("incorrect_feature_window", features.filter(
            F.col("feature_window_seconds") != config["feature_window_seconds"]
        ).count())
        forbidden = {"src_ip_hash", "dst_ip_hash", "src_subnet", "dst_subnet", "src_ip_synthetic",
                     "target_is_attack", "target_attack_type", "flow_id", "event_time", "source_file",
                     "ingested_at", "ip_aggregates_available", "feature_window_seconds", "asset_id", "label"}
        check("forbidden_model_inputs", len(forbidden.intersection(model_inputs(features, True).columns)))
        marker = spark.read.format("delta").load(f"{directory}/run_metrics").orderBy(F.col("batch_id").desc()).first()
        check("incomplete_publication", int(marker.flow_count != totals.flows or marker.cube_rows != cube.count()))
        register_gold_views(spark, root, run)
        print(json.dumps({"silver_flows": totals.flows, "gold_features": features.count(),
                          "cube_rows": cube.count(), "feature_window_seconds": config["feature_window_seconds"],
                          "real_ip_feature_rows": features.filter("ip_aggregates_available").count(),
                          "labelled_attack_flows": totals.attacks}), flush=True)
        spark.sql("SELECT target_attack_type, COUNT(*) AS flows FROM gold_features GROUP BY target_attack_type").show(truncate=False)
        spark.sql("""SELECT asset_id, asset_criticality, SUM(flow_count) AS flows FROM gold_cube
                     WHERE time_grain='day' AND asset_id IS NOT NULL
                     GROUP BY asset_id, asset_criticality ORDER BY asset_id""").show()
    finally:
        for df in (silver, features, cube):
            df.unpersist()
    if failures:
        raise RuntimeError(f"Gold validation failed: {', '.join(failures)}")
    print("OK: Gold coverage, conservation, feature contract and publication validated.", flush=True)


if __name__ == "__main__":
    spark = create_spark("check-gold")
    try:
        verify(spark, run=os.getenv("GOLD_RUN", "default"))
    finally:
        spark.stop()
