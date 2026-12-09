"""Gold integration tests with exact expected counts and isolated Delta tables."""
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from common import create_spark
from gold_pipeline import GoldProcessor, enable_cdf, exists
from gold_transform import (BASE_FEATURES, IP_FEATURES, analytics_cube, feature_table,
                            model_inputs, register_gold_views)
from silver_transform import FLOW_COLUMNS


def flow(name, second, port=80, **overrides):
    row = {spec["column"]: 1 if spec["type"] == "long" else 1.0 for spec in FLOW_COLUMNS}
    row.update(flow_id=name, event_time=datetime(2018, 2, 20, 10) + timedelta(seconds=second),
               source_file="Thuesday-20-02-2018_TrafficForML_CICFlowMeter.csv",
               ingested_at=datetime(2026, 12, 9), src_ip_hash="a" * 64, src_subnet="172.31.64.0/24",
               src_ip_synthetic=False, dst_port=port, protocol=6, label="Benign", asset_id=1,
               asset_criticality=2, asset_match_status="apparie", rst_flag_cnt=0, syn_flag_cnt=0,
               tot_fwd_pkts=1, tot_bwd_pkts=1, totlen_fwd_pkts=100, totlen_bwd_pkts=50)
    row.update(overrides)
    return row


class GoldTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("test-gold")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fixtures(self):
        return self.spark.createDataFrame([
            flow("a", 0), flow("b", 0, 443, rst_flag_cnt=1),
            flow("c", 60, 22, syn_flag_cnt=1, tot_bwd_pkts=0, label="SSH-Bruteforce"),
            flow("d", 120), flow("e", 300), flow("peer", 300, 443),
            flow("synthetic", 119, src_ip_synthetic=True, label="DDoS attacks-LOIC-HTTP"),
            flow("udp", 299, 53, protocol=17, src_ip_hash="b" * 64, rst_flag_cnt=1),
            flow("other", 300, src_ip_hash="b" * 64),
        ])

    def test_01_causal_windows_and_leakage(self):
        rows = self.fixtures()
        long = {row.flow_id: row for row in feature_table(rows, 300).collect()}
        short = {row.flow_id: row for row in feature_table(rows, 60).collect()}
        self.assertEqual(long["a"].prior_connections, 0)
        self.assertEqual(long["b"].prior_connections, 0)  # equal timestamp peers excluded
        self.assertEqual(long["c"].prior_connections, 2)
        self.assertEqual(long["c"].prior_distinct_dst_ports, 2)
        self.assertEqual(long["d"].prior_connections, 3)
        self.assertEqual(long["d"].prior_suspected_failures, 2)
        self.assertEqual(short["d"].prior_connections, 1)  # exact lower bound is inclusive
        self.assertEqual(long["e"].prior_connections, 4)
        self.assertEqual(short["e"].prior_connections, 0)
        self.assertEqual(long["peer"].prior_connections, 4)
        self.assertEqual(long["other"].prior_connections, 1)
        self.assertEqual(long["other"].prior_suspected_failures, 0)  # UDP RST is not a TCP failure
        for name in IP_FEATURES:
            self.assertIsNone(long["synthetic"][name])
        self.assertFalse(long["synthetic"].ip_aggregates_available)
        features = feature_table(rows, 300)
        self.assertEqual(model_inputs(features).columns, BASE_FEATURES)
        self.assertEqual(model_inputs(features, True).count(), 8)
        forbidden = {"label", "target_is_attack", "target_attack_type", "flow_id", "event_time",
                     "src_ip_hash", "src_subnet", "src_ip_synthetic", "ip_aggregates_available"}
        self.assertFalse(forbidden.intersection(model_inputs(features, True).columns))
        # Changing truth labels cannot change any model input or window count.
        relabelled = feature_table(rows.withColumn("label", F.lit("Bot")), 300)
        self.assertEqual(model_inputs(features).exceptAll(model_inputs(relabelled)).count(), 0)
        left = features.select("flow_id", *IP_FEATURES)
        self.assertEqual(left.exceptAll(relabelled.select("flow_id", *IP_FEATURES)).count(), 0)

    def test_02_cube_conservation_and_unknown_assets(self):
        rows = self.fixtures().withColumn("asset_id", F.lit(None).cast("long"))
        cube = analytics_cube(rows).cache()
        try:
            totals = cube.groupBy("time_grain").agg(
                F.sum("flow_count").alias("flows"), F.sum("byte_count").alias("bytes"),
                F.sum("packet_count").alias("packets"), F.sum("labelled_attack_count").alias("attacks")
            ).collect()
            self.assertEqual(len(totals), 3)
            for row in totals:
                self.assertEqual((row.flows, row.bytes, row.packets, row.attacks), (9, 1350, 17, 2))
            self.assertEqual(cube.filter("asset_id IS NOT NULL").count(), 0)
            self.assertEqual(cube.groupBy("cube_id").count().filter("count > 1").count(), 0)
            self.assertFalse({"alert_count", "risk_score"}.intersection(cube.columns))
        finally:
            cube.unpersist()

    def test_03_partial_retry_cdf_updates_deletes_and_late_flows(self):
        root = tempfile.mkdtemp(prefix="gold-test-", dir="/lakehouse")
        processor = GoldProcessor(self.spark, root, "test", 300)
        initial = self.spark.createDataFrame([flow("a", 0), flow("b", 0, 443), flow("c", 60, 22)])

        def cdf(df, version, kind):
            return df.withColumn("_change_type", F.lit(kind)).withColumn("_commit_version", F.lit(version).cast("long")).withColumn(
                "_commit_timestamp", F.lit(datetime(2026, 12, 9))
            )

        first = cdf(initial, 0, "insert")
        real_write = processor.write_snapshot
        def interrupted(df, name):
            if name == "features":
                raise RuntimeError("simulated interruption between Gold tables")
            real_write(df, name)
        with patch.object(processor, "write_snapshot", side_effect=interrupted):
            with self.assertRaisesRegex(RuntimeError, "simulated interruption"):
                processor(first, 0)
        self.assertFalse(exists(processor.path("run_metrics")))
        processor(first, 0)
        processor(first, 0)
        read = lambda name: self.spark.read.format("delta").load(processor.path(name))
        self.assertEqual(read("features").count(), 3)
        self.assertEqual(read("run_metrics").count(), 1)

        old = initial.filter("flow_id = 'a'")
        changed = old.withColumn("asset_criticality", F.lit(4).cast("long"))
        processor(cdf(old, 1, "update_preimage").unionByName(cdf(changed, 1, "update_postimage")), 1)
        minute = read("cube").filter("time_grain = 'minute' AND dst_port = 80")
        self.assertEqual(minute.first().asset_criticality, 4)
        self.assertEqual(minute.count(), 1)  # the previous cube group disappeared
        processor(cdf(initial.filter("flow_id = 'b'"), 2, "delete"), 2)
        self.assertEqual(read("features").count(), 2)
        self.assertEqual(read("features").filter("flow_id = 'c'").first().prior_connections, 1)
        late = self.spark.createDataFrame([flow("late", 30, 53)])
        processor(cdf(late, 3, "insert"), 3)
        self.assertEqual(read("features").filter("flow_id = 'c'").first().prior_connections, 2)
        self.assertEqual(read("features").filter("flow_id = 'a'").first().prior_connections, 0)
        processor(cdf(initial.filter("flow_id = 'b'"), 1, "insert"), 4)
        self.assertEqual(read("features").count(), 3)  # stale CDF cannot resurrect a deleted flow
        register_gold_views(self.spark, root, "test")
        self.assertEqual(self.spark.sql("SELECT SUM(flow_count) n FROM gold_cube WHERE time_grain='day'").first().n, 3)
        with self.assertRaises(ValueError):
            GoldProcessor(self.spark, root, "test", 60)
        with self.assertRaises(ValueError):
            GoldProcessor(self.spark, root, "../bad", 300)
        with self.assertRaises(ValueError):
            GoldProcessor(self.spark, root, "zero", 0)

    def test_04_enable_cdf(self):
        path = tempfile.mkdtemp(prefix="gold-cdf-", dir="/lakehouse") + "/flows"
        self.spark.createDataFrame([flow("cdf", 0)]).write.format("delta").save(path)
        enable_cdf(self.spark, path)
        before = self.spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first().version
        enable_cdf(self.spark, path)
        self.assertEqual(self.spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first().version, before)
        self.spark.sql(f"UPDATE delta.`{path}` SET asset_criticality=4 WHERE flow_id='cdf'")
        changes = self.spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", before).load(path)
        self.assertEqual({row._change_type for row in changes.collect()}, {"update_preimage", "update_postimage"})
        # Structured Streaming supplies a cloned SparkSession to foreachBatch.
        # A temp view created there must be queried using that same session.
        root = tempfile.mkdtemp(prefix="gold-streaming-test-", dir="/lakehouse")
        processor = GoldProcessor(self.spark, root, "streaming", 300)
        stream = self.spark.readStream.format("delta").option("readChangeFeed", "true").load(path)
        query = stream.writeStream.foreachBatch(processor).option(
            "checkpointLocation", f"{root}/checkpoint"
        ).trigger(availableNow=True).start()
        query.awaitTermination()
        self.assertEqual(self.spark.read.format("delta").load(processor.path("features")).count(), 1)
        self.assertEqual(self.spark.read.format("delta").load(processor.path("cube")).first().asset_criticality, 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
