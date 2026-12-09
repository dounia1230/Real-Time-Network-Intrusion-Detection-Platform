"""Tests d'intégration Spark / Delta / GX sur une racine isolée, sans modifier Kafka."""
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import create_spark
import silver_pipeline
from silver_pipeline import SilverProcessor
from silver_quality import QualityValidator
from silver_transform import (FLOW_COLUMNS, FLAGS, get_salt, ip_metadata, lock_salt,
                              normalize_cdc, normalize_flows)

SALT = "test-only-secret-32-characters-long-never-use-in-production"
ENVELOPE = "topic string, partition int, offset long, key string, value string, bronze_ingested_at timestamp"


def flow(**changes):
    value = {spec["source"]: "1" for spec in FLOW_COLUMNS}
    value.update({"Dst Port": "80", "Protocol": "6", "Label": "Benign",
                  "Src IP": "172.31.64.2", "Dst IP": "172.31.69.25",
                  "Timestamp": "14/02/2018 10:00:00", "event_time": "2018-02-14T10:00:00",
                  "source_file": "Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv",
                  "ingested_at": "2026-12-09T12:00:00+00:00", "src_ip_synthetic": False})
    value.update(changes)
    return value


def asset(criticality=4):
    return {"asset_id": 1, "hostname": "web-test", "ip": "172.31.69.25", "role": "web",
            "owner_name": "PRIVATE OWNER", "owner_team": "Web", "criticality": criticality,
            "updated_at": "2026-12-09T12:00:00Z"}


def record(table, offset, value, key=None):
    topic = "flows.raw" if table == "flows" else f"soc.public.{table}"
    return (topic, 0, offset, json.dumps(key) if key else "test", json.dumps(value), datetime(2026, 12, 9))


class SilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("test-silver")
        cls.quality = QualityValidator()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_01_privacy_and_salt(self):
        first = ip_metadata("2001:db8::1", SALT)
        self.assertEqual(first, ip_metadata("2001:0db8:0:0:0:0:0:1", SALT))
        self.assertNotEqual(first[0], ip_metadata("2001:db8::1", SALT + "x")[0])
        self.assertEqual(len(first[0]), 64)
        self.assertEqual(ip_metadata("invalid", SALT), (None, None, False))
        root = tempfile.mkdtemp(prefix="silver-salt-")
        lock_salt(root, SALT)
        lock_salt(root, SALT)
        with self.assertRaises(ValueError):
            lock_salt(root, SALT + "x")
        saved = os.environ.pop("IP_HASH_SALT", None)
        try:
            with self.assertRaises(ValueError):
                get_salt()
        finally:
            if saved is not None:
                os.environ["IP_HASH_SALT"] = saved

    def test_02_quality_and_schema(self):
        cases = [
            ({}, None), ({"Dst Port": "70000"}, "dst_port_range"),
            ({"Dst Port": "80.5"}, "dst_port_required"), ({"Protocol": "1"}, "protocol_known"),
            ({"Label": "Unknown"}, "label_known"), ({"Flow Byts/s": "Infinity"}, "finite_numbers"),
            ({"Flow Pkts/s": "NaN"}, "finite_numbers"), ({"Flow Duration": "-1"}, "nonnegative_statistics"),
            ({"event_time": "1970-01-01T10:00:00"}, "timestamp_valid"),
            ({"Src IP": "invalid"}, "src_ip_valid"), ({"Dst IP": "invalid"}, "dst_ip_valid"),
            ({"Src Port": "70000"}, "src_port_valid"), ({"Src Port": "abc"}, "src_port_valid"),
            ({"Flow Duration": None}, "finite_numbers"), ({"Label": None}, "label_required"),
            ({"source_file": "unknown.csv"}, "timestamp_valid"),
            ({"Init Fwd Win Byts": "-1", "Init Bwd Win Byts": "-1", "Label": "Infilteration"}, None),
            ({"Dst IP": None, "Flow Duration": "0"}, None),
            ({"event_time": "not-a-date"}, "timestamp_valid"),
        ]
        rows = [record("flows", index, flow(**changes)) for index, (changes, _) in enumerate(cases)]
        rows.append(("flows.raw", 0, len(rows), "test", "{broken", datetime(2026, 12, 9)))
        df = normalize_flows(self.spark.createDataFrame(rows, ENVELOPE), SALT)
        checked = self.quality.annotate(df, "flows").cache()
        try:
            self.quality.validate(checked, "flows")
            actual = {row.offset: row for row in checked.collect()}
            for index, (_, reason) in enumerate(cases):
                with self.subTest(index=index):
                    if reason:
                        self.assertIn(reason, actual[index].rejection_reasons)
                    else:
                        self.assertEqual(actual[index].rejection_reasons, [])
                    for flag in FLAGS:
                        self.assertIsNotNone(actual[index][flag])
            self.assertIn("json_valid", actual[len(cases)].rejection_reasons)
            self.assertIsNone(actual[16].init_fwd_win_byts)
            self.assertEqual(actual[16].label, "Infiltration")
            self.assertEqual(actual[0].dst_ip_hash, ip_metadata("172.31.69.25", SALT)[0])
            self.assertEqual(actual[0].src_subnet, "172.31.64.0/24")
            self.assertNotIn("value", df.columns)
            self.assertNotIn("Src IP", df.columns)
            self.assertEqual(dict(df.dtypes)["tot_fwd_pkts"], "bigint")
        finally:
            checked.unpersist()

    def test_03_cdc_validation_and_minimization(self):
        rows = [record("assets", 0, {"op": "r", "after": asset()}, {"asset_id": 1}),
                record("assets", 1, {"op": "u", "after": asset(5)}, {"asset_id": 1}),
                record("assets", 2, {"op": "d", "before": asset()}, {"asset_id": 1})]
        df = normalize_cdc(self.spark.createDataFrame(rows, ENVELOPE), "assets", SALT)
        values = {row.offset: row for row in df.collect()}
        self.assertTrue(values[0].cdc_valid)
        self.assertFalse(values[1].cdc_valid)
        self.assertTrue(values[2].cdc_valid)
        self.assertTrue(values[2].is_deleted)
        self.assertNotIn("ip", df.columns)
        self.assertNotIn("owner_name", df.columns)
        self.assertNotIn("PRIVATE OWNER", df.toJSON().collect()[0])

    def test_04_pipeline_retries_dedup_and_current_assets(self):
        root = tempfile.mkdtemp(prefix="silver-integration-", dir="/lakehouse")
        processor = SilverProcessor(self.spark, root, SALT)
        initial = [record("assets", 0, {"op": "r", "after": asset()}, {"asset_id": 1}),
                   record("flows", 0, flow()), record("flows", 1, flow()),
                   record("flows", 2, flow(**{"Dst Port": "99999"}))]
        real_merge = silver_pipeline.merge
        def interrupt_after_flows(*args, **kwargs):
            real_merge(*args, **kwargs)
            if args[1] == processor.path("flows"):
                raise RuntimeError("interruption simulée après écriture des flux")
        with patch("silver_pipeline.merge", side_effect=interrupt_after_flows):
            with self.assertRaisesRegex(RuntimeError, "interruption simulée"):
                processor(self.spark.createDataFrame(initial, ENVELOPE), 0)
        self.assertFalse(silver_pipeline.exists(processor.path("quality_metrics")))
        # Le retry doit compléter l'audit et la quarantaine malgré les tables déjà écrites.
        processor(self.spark.createDataFrame(initial, ENVELOPE), 0)
        read = lambda name: self.spark.read.format("delta").load(processor.path(name))
        self.assertEqual(read("flows").count(), 1)
        self.assertEqual(read("flows").first().asset_criticality, 4)
        self.assertEqual(read("quarantine").count(), 1)
        self.assertEqual(read("quality_events").count(), 4)
        # Simuler une reprise après toutes les écritures mais avant le commit du checkpoint.
        processor(self.spark.createDataFrame(initial, ENVELOPE), 0)
        self.assertEqual(read("quality_metrics").count(), 3)
        # Même flux dans un autre micro-batch + mise à jour CDC.
        update = [record("assets", 1, {"op": "u", "after": asset(2)}, {"asset_id": 1}),
                  record("flows", 3, flow())]
        processor(self.spark.createDataFrame(update, ENVELOPE), 1)
        self.assertEqual(read("flows").count(), 1)
        self.assertEqual(read("flows").first().asset_criticality, 2)
        self.assertEqual(read("quality_events").count(), 6)
        delete = [record("assets", 2, {"op": "d", "before": asset(2)}, {"asset_id": 1})]
        processor(self.spark.createDataFrame(delete, ENVELOPE), 2)
        result = read("flows").first()
        self.assertIsNone(result.asset_id)
        self.assertEqual(result.asset_match_status, "inconnu")
        self.assertTrue(read("assets").first().is_deleted)
        # Un événement plus ancien, même reçu après le DELETE, ne ressuscite pas l'actif.
        processor(self.spark.createDataFrame(initial[:1], ENVELOPE), 3)
        self.assertTrue(read("assets").first().is_deleted)
        self.assertEqual(read("quarantine").count(), 1)
        self.assertEqual(read("quality_events").count(), 7)


if __name__ == "__main__":
    unittest.main(verbosity=2)
