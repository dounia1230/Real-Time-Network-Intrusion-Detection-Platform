"""Resolve one production bundle, then load its exact Spark model versions."""
import hashlib
import json
import os
from pathlib import Path

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient

from common_ml import MODEL_NAME, MODEL_FEATURES
from gold_transform import BASE_FEATURES, CONTRACT_PATH


def resolve_production():
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    client = MlflowClient()
    version = client.get_model_version_by_alias(MODEL_NAME, "production")
    uri = f"models:/{MODEL_NAME}/{version.version}"
    directory = mlflow.artifacts.download_artifacts(artifact_uri=uri)
    manifest = json.loads((Path(directory) / "manifest.json").read_text(encoding="utf-8"))
    if manifest["feature_contract_sha256"] != hashlib.sha256(CONTRACT_PATH.read_bytes()).hexdigest():
        raise ValueError("Production model feature contract differs from deployed code")
    if manifest["features"] not in (BASE_FEATURES, MODEL_FEATURES):
        raise ValueError("Production model input order differs from the deployed allowlist")
    return str(version.version), manifest


def load_production():
    version, manifest = resolve_production()
    binary = mlflow.spark.load_model(mlflow.artifacts.download_artifacts(artifact_uri=manifest["models"]["binary"]))
    attack = mlflow.spark.load_model(mlflow.artifacts.download_artifacts(artifact_uri=manifest["models"]["attack"]))
    return version, manifest, binary, attack
