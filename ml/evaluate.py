"""Select threshold on validation, then evaluate the frozen test partition once."""
import argparse
import os
from pathlib import Path

import mlflow
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, create_spark
from common_ml import confusion_report, read_json, write_json
from inference import infer


def predict(binary, attack, df, classes, threshold):
    return df.select("flow_id", "target_is_attack", "target_attack_type").join(
        infer(binary, attack, df, classes, threshold), "flow_id"
    )


def binary_report(predictions):
    return confusion_report(predictions.select(F.col("target_is_attack").cast("string").alias("truth"),
                                              F.col("prediction_is_attack").cast("string").alias("prediction")), labels=["0", "1"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="local")
    args = parser.parse_args()
    root = Path(LAKEHOUSE_ROOT) / "ml/candidates" / args.candidate
    if (root / "evaluation.json").exists():
        raise SystemExit("Evaluation already completed; do not repeatedly inspect the held-out test")
    metadata = read_json(root / "fit.json")
    spark = create_spark("soc-evaluate")
    try:
        binary, attack = [PipelineModel.load(str(root / name)) for name in ("binary", "attack")]
        validation = spark.read.format("delta").load(str(root / "data/validation"))
        # Infer probabilities once; threshold selection never reads the test set.
        val = predict(binary, attack, validation, metadata["classes"], 0.5).cache()
        candidates = []
        for threshold in (0.3, 0.4, 0.5, 0.6, 0.7):
            selected = val.withColumn("prediction_is_attack", (F.col("attack_probability") >= threshold).cast("int"))
            report = binary_report(selected)
            candidates.append((report["macro_f1_supported"], threshold))
        _, threshold = max(candidates, key=lambda item: (item[0], -abs(item[1] - 0.5)))
        validation_result = binary_report(val.withColumn("prediction_is_attack", (F.col("attack_probability") >= threshold).cast("int")))
        test = spark.read.format("delta").load(str(root / "data/test"))
        predictions = predict(binary, attack, test, metadata["classes"], threshold).cache()
        binary_result = binary_report(predictions)
        type_result = confusion_report(predictions.select(F.col("target_attack_type").alias("truth"),
                                                          F.col("prediction_attack_type").alias("prediction")),
                                       labels=["Benign", *metadata["classes"]])
        baseline = test.select(F.col("target_is_attack").cast("string").alias("truth"),
                               F.lit(str(metadata["majority_binary"])).alias("prediction"))
        baseline_result = confusion_report(baseline, labels=["0", "1"])
        unseen = sorted(set(metadata["support"]["test"]) - {"Benign", *metadata["classes"]})
        result = {"threshold": threshold, "validation_binary": validation_result,
                  "test_binary": binary_result, "test_type": type_result, "majority_baseline": baseline_result,
                  "unseen_test_classes": unseen, "test_classes_present": sorted(metadata["support"]["test"]),
                  "validation_gate_passed": validation_result["macro_f1_supported"] >= 0.5,
                  "limitations": ["Metrics concern a stratified local sample, not production prevalence.",
                                  "Global temporal holdout does not evaluate classes absent from its period.",
                                  "Zero-support classes are marked unevaluated; all-label and supported macro F1 differ."]}
        predictions.write.format("delta").save(str(root / "test_predictions"))
        write_json(root / "evaluation.json", result)
        with mlflow.start_run(run_id=metadata["run_id"]):
            mlflow.log_metrics({"validation_binary_macro_f1": validation_result["macro_f1_supported"],
                               "test_binary_macro_f1": binary_result["macro_f1_supported"],
                               "test_type_macro_f1_supported": type_result["macro_f1_supported"],
                               "test_type_macro_f1_all_labels": type_result["macro_f1_all_labels"],
                               "baseline_binary_macro_f1": baseline_result["macro_f1_supported"]})
            mlflow.log_dict(result, "evaluation.json")
        print({"test_binary_macro_f1": binary_result["macro_f1_supported"],
               "test_type_macro_f1_supported": type_result["macro_f1_supported"], "unseen": unseen}, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
