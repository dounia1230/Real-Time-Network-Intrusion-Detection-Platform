"""Fit the two required Spark MLlib Random Forest stages on frozen temporal data."""
import argparse
import hashlib
import os
from datetime import datetime, timezone
from pathlib import Path

import mlflow
from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, create_spark
from common_ml import code_fingerprint, forest_pipeline, temporal_splits, type_labels, weighted, write_json
from gold_transform import CONTRACT_PATH
from common_ml import MODEL_FEATURES as BASE_FEATURES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="local")
    parser.add_argument("--trees", type=int, default=24)
    parser.add_argument("--depth", type=int, default=8)
    parser.add_argument("--train-end", default="2018-03-02T12:00:00")
    parser.add_argument("--validation-end", default="2018-03-02T14:00:00")
    args = parser.parse_args()
    if not args.candidate.replace("-", "").replace("_", "").isalnum():
        parser.error("Invalid candidate name")
    root = Path(LAKEHOUSE_ROOT) / "ml/candidates" / args.candidate
    if (root / "fit.json").exists():
        raise SystemExit("Candidate already fitted; choose a new name")
    root.mkdir(parents=True, exist_ok=True)
    spark = create_spark("soc-train")
    try:
        source = f"{LAKEHOUSE_ROOT}/gold/{os.getenv('GOLD_RUN', 'default')}/features"
        version = spark.sql(f"DESCRIBE HISTORY delta.`{source}` LIMIT 1").first().version
        data = spark.read.format("delta").option("versionAsOf", version).load(source).filter(
            "source_file NOT LIKE 'demo-live-%'"
        )
        original = data.count()
        source_code_hash = code_fingerprint()
        splits = temporal_splits(data, args.train_end, args.validation_end)
        support = {}
        for name, df in splits.items():
            path = str(root / "data" / name)
            df.write.format("delta").mode("overwrite").save(path)
            rows = df.groupBy("target_attack_type").count().collect()
            support[name] = {row.target_attack_type: row["count"] for row in rows}
            if sum(support[name].values()) < 20:
                raise ValueError(f"Insufficient {name} observations after temporal purge and deduplication")
        train = spark.read.format("delta").load(str(root / "data/train")).cache()
        binary_train = weighted(train.withColumn("__label", F.col("target_is_attack").cast("double")))
        if binary_train.select("__label").distinct().count() != 2:
            raise ValueError("Binary training needs benign and attack observations")
        attacks = train.filter("target_is_attack=1")
        classes = sorted(row.target_attack_type for row in attacks.select("target_attack_type").distinct().collect())
        if len(classes) < 2:
            raise ValueError("Type training needs at least two attack classes")
        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
        mlflow.set_experiment("soc-intrusion")
        with mlflow.start_run(run_name=args.candidate) as run:
            params = {"trees": args.trees, "depth": args.depth, "seed": 42, "train_end": args.train_end,
                      "validation_end": args.validation_end, "purge_gap_seconds": 300, "feature_count": len(BASE_FEATURES),
                      "gold_version": version, "class_weighting": "inverse_frequency_train_only", "source_rows": original}
            mlflow.log_params(params)
            mlflow.set_tags({"evaluation_scope": "local_stratified_sample_global_temporal_holdout",
                             "code_sha256": source_code_hash, "feature_contract_sha256": hashlib.sha256(CONTRACT_PATH.read_bytes()).hexdigest()})
            binary = forest_pipeline(binary_train, "binary", args.trees, args.depth).fit(binary_train)
            binary.write().overwrite().save(str(root / "binary"))
            type_train = weighted(type_labels(attacks, classes))
            attack = forest_pipeline(type_train, "type", args.trees, args.depth).fit(type_train)
            attack.write().overwrite().save(str(root / "attack"))
            majority = train.groupBy("target_is_attack").count().orderBy(F.col("count").desc()).first().target_is_attack
            metadata = {"candidate": args.candidate, "run_id": run.info.run_id, "params": params,
                        "classes": classes, "support": support, "majority_binary": int(majority),
                        "source": source, "source_version": version, "code_sha256": source_code_hash,
                        "feature_contract_sha256": hashlib.sha256(CONTRACT_PATH.read_bytes()).hexdigest(),
                        "features": BASE_FEATURES, "created_at": datetime.now(timezone.utc).isoformat()}
            write_json(root / "fit.json", metadata)
            mlflow.log_dict(metadata, "fit.json")
        print({"candidate": args.candidate, "support": support, "attack_classes": len(classes)}, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
