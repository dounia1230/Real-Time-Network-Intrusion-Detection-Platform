"""Register the evaluated Spark models and a pinned two-stage bundle in MLflow."""
import argparse
import os
import tempfile
from pathlib import Path

import mlflow
import mlflow.spark
from mlflow.models import Model
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel

from common import LAKEHOUSE_ROOT, create_spark
from common_ml import MODEL_NAME, read_json, write_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", default="local")
    parser.add_argument("--promote", action="store_true")
    args = parser.parse_args()
    root = Path(LAKEHOUSE_ROOT) / "ml/candidates" / args.candidate
    metadata, evaluation = read_json(root / "fit.json"), read_json(root / "evaluation.json")
    if (root / "registry.json").exists():
        print(read_json(root / "registry.json"))
        return
    if args.promote and not evaluation["validation_gate_passed"]:
        raise ValueError("Validation quality gate failed; production alias not changed")
    spark = create_spark("soc-register")
    try:
        versions = {}
        with mlflow.start_run(run_id=metadata["run_id"]):
            for name in ("binary", "attack"):
                model = PipelineModel.load(str(root / name))
                # Hadoop cannot write to the HTTP artifact-proxy URI. Save the
                # Spark flavor locally, then upload with the authenticated client.
                with tempfile.TemporaryDirectory() as temporary:
                    local = str(Path(temporary) / "model")
                    mlflow.spark.save_model(model, path=local,
                                           pip_requirements=["mlflow==3.17.1", "pyspark==3.5.9"])
                    mlflow.log_artifacts(local, artifact_path=f"{name}_model")
                registered = mlflow.register_model(f"runs:/{metadata['run_id']}/{name}_model", f"{MODEL_NAME}-{name}")
                versions[name] = f"models:/{MODEL_NAME}-{name}/{registered.version}"
            manifest = {**metadata, "models": versions, "threshold": evaluation["threshold"],
                        "evaluation": evaluation, "deployment_scope": "local_demo_temporal_holdout_limited_class_coverage"}
            with tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                write_json(directory / "manifest.json", manifest)
                Model(run_id=metadata["run_id"], artifact_path="bundle",
                      flavors={"soc_two_stage": {"manifest": "manifest.json"}}).save(str(directory / "MLmodel"))
                mlflow.log_artifacts(str(directory), artifact_path="bundle")
            bundle = mlflow.register_model(f"runs:/{metadata['run_id']}/bundle", MODEL_NAME)
        client = MlflowClient()
        client.set_model_version_tag(MODEL_NAME, bundle.version, "validation_scope", "local_sample_limited_test_classes")
        if args.promote:
            client.set_registered_model_alias(MODEL_NAME, "production", bundle.version)
        result = {"model": MODEL_NAME, "version": bundle.version, "models": versions,
                  "production_alias_updated": args.promote, "run_id": metadata["run_id"]}
        write_json(root / "registry.json", result)
        print(result, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
