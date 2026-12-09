"""Pure Gold transformations: observed analytics and leakage-controlled features."""
import json
from pathlib import Path

from pyspark.sql import Window, functions as F


CONTRACT_PATH = Path(__file__).parent / "quality/ml_feature_contract.json"
CONTRACT = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
BASE_FEATURES = CONTRACT["base_features"]
IP_FEATURES = CONTRACT["real_ip_extra_features"]
DIMENSIONS = ["protocol", "dst_port", "src_subnet", "src_ip_synthetic", "asset_id",
              "asset_criticality", "asset_match_status", "attack_type"]


def analytics_cube(flows):
    # These attack counts use dataset labels, not predictions or generated alerts.
    expanded = flows.select(
        *[F.col(name) for name in DIMENSIONS if name != "attack_type"],
        F.col("label").alias("attack_type"),
        (F.col("totlen_fwd_pkts") + F.col("totlen_bwd_pkts")).alias("flow_bytes"),
        (F.col("tot_fwd_pkts") + F.col("tot_bwd_pkts")).alias("flow_packets"),
        F.explode(F.array(*[
            F.struct(F.lit(grain).alias("grain"), F.date_trunc(grain, "event_time").alias("bucket"))
            for grain in ("minute", "hour", "day")
        ])).alias("time"),
    )
    grouped = expanded.groupBy(
        F.col("time.grain").alias("time_grain"), F.col("time.bucket").alias("bucket_start"), *DIMENSIONS
    ).agg(
        F.count("*").alias("flow_count"), F.sum("flow_bytes").alias("byte_count"),
        F.sum("flow_packets").alias("packet_count"),
        F.sum(F.when(F.col("attack_type") != "Benign", 1).otherwise(0)).alias("labelled_attack_count"),
    )
    return grouped.withColumn("cube_id", F.sha2(F.to_json(
        F.struct("time_grain", "bucket_start", *DIMENSIONS), {"ignoreNullFields": "false"}
    ), 256))


def feature_table(flows, window_seconds):
    if window_seconds < 1:
        raise ValueError("The feature window must be positive")
    # [t-window, t): exclude the current flow AND all equal-timestamp peers.
    prior = Window.partitionBy("src_ip_hash").orderBy(F.unix_micros("event_time")).rangeBetween(
        -window_seconds * 1_000_000, -1
    )
    eligible = (F.col("src_ip_synthetic") == F.lit(False)) & F.col("src_ip_hash").isNotNull()
    real = flows.filter(eligible).withColumn("prior_connections", F.count("*").over(prior))
    real = real.withColumn("prior_distinct_dst_ports", F.size(F.collect_set("dst_port").over(prior)).cast("long"))
    suspected_failure = (F.col("protocol") == 6) & (
        (F.col("rst_flag_cnt") > 0) | ((F.col("syn_flag_cnt") > 0) & (F.col("tot_bwd_pkts") == 0))
    )
    real = real.withColumn("prior_suspected_failures", F.coalesce(
        F.sum(F.when(suspected_failure, 1).otherwise(0)).over(prior), F.lit(0)
    ))
    unavailable = flows.filter(~F.coalesce(eligible, F.lit(False))).withColumns(
        {name: F.lit(None).cast("long") for name in IP_FEATURES}
    )
    combined = real.unionByName(unavailable)
    return combined.select(
        "flow_id", "event_time", "source_file", "ingested_at", *BASE_FEATURES, *IP_FEATURES,
        F.coalesce(eligible, F.lit(False)).alias("ip_aggregates_available"),
        F.lit(window_seconds).cast("int").alias("feature_window_seconds"),
        (F.col("label") != "Benign").cast("int").alias("target_is_attack"),
        F.col("label").alias("target_attack_type"),
    )


def model_inputs(df, with_real_ip_aggregates=False):
    """Select model inputs explicitly; identifiers, times and targets cannot enter X."""
    if with_real_ip_aggregates:
        df = df.filter(F.col("ip_aggregates_available"))
    return df.select(*(BASE_FEATURES + (IP_FEATURES if with_real_ip_aggregates else [])))


def register_gold_views(spark, root, run="default"):
    for table in ("cube", "features", "run_metrics"):
        spark.read.format("delta").load(f"{root}/gold/{run}/{table}").createOrReplaceTempView(f"gold_{table}")
