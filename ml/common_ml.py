"""Shared feature preparation, reproducible temporal splits and metric definitions."""
import hashlib
import json
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import Imputer, SQLTransformer, VectorAssembler
from pyspark.sql import Window, functions as F

from gold_transform import BASE_FEATURES, CONTRACT_PATH


MODEL_NAME = "soc-intrusion"
IP_FEATURES = ["prior_connections", "prior_distinct_dst_ports", "prior_suspected_failures"]
MODEL_FEATURES = BASE_FEATURES + IP_FEATURES
NULLABLE = ["init_fwd_win_byts", "init_bwd_win_byts"] + IP_FEATURES


def canonical_features(df):
    return df.withColumns({name: F.col(name).cast("double") for name in MODEL_FEATURES})


def temporal_splits(df, train_end="2018-03-02T12:00:00", validation_end="2018-03-02T14:00:00", gap_seconds=300, seed=42):
    if train_end >= validation_end or gap_seconds < 0:
        raise ValueError("Invalid temporal boundaries")
    df = canonical_features(df)
    fingerprint = F.sha2(F.to_json(F.struct(*MODEL_FEATURES), {"ignoreNullFields": "false"}), 256)
    # Exact input-vector duplicates remain in their earliest time period. Never
    # move a later observation into the training partition.
    df = df.withColumn("input_fingerprint", fingerprint)
    order = Window.partitionBy("input_fingerprint").orderBy("event_time", "flow_id")
    df = df.withColumn("_rn", F.row_number().over(order)).filter("_rn=1").drop("_rn")
    boundary1, boundary2 = F.to_timestamp(F.lit(train_end)), F.to_timestamp(F.lit(validation_end))
    train = df.filter(F.col("event_time") < boundary1)
    validation = df.filter((F.col("event_time") >= boundary1 + F.expr(f"INTERVAL {gap_seconds} SECONDS"))
                           & (F.col("event_time") < boundary2))
    test = df.filter(F.col("event_time") >= boundary2 + F.expr(f"INTERVAL {gap_seconds} SECONDS"))
    # Bounded training only; validation and test are not resampled here.
    limit = F.when(F.col("target_is_attack") == 0, 2000).otherwise(1000)
    selection = Window.partitionBy("source_file", "target_attack_type").orderBy(F.xxhash64("flow_id", F.lit(seed)))
    train = train.withColumn("_rank", F.row_number().over(selection)).filter(F.col("_rank") <= limit).drop("_rank")
    return {"train": train, "validation": validation, "test": test}


def weighted(df):
    counts = df.groupBy("__label").count()
    total, classes = df.count(), counts.count()
    return df.join(counts, "__label").withColumn("class_weight", F.lit(total / classes) / F.col("count")).drop("count")


def forest_pipeline(train, prefix, trees=24, depth=8, seed=42):
    all_missing = train.agg(*[F.count(name).alias(name) for name in NULLABLE]).first().asDict()
    projections = []
    for name in MODEL_FEATURES:
        expression = "0.0" if name in NULLABLE and all_missing[name] == 0 else f"CAST(`{name}` AS DOUBLE)"
        projections.append(f"{expression} AS `{prefix}_{name}`")
    prepare = SQLTransformer(statement="SELECT *, " + ", ".join(projections) + " FROM __THIS__")
    missing_inputs = [f"{prefix}_{name}" for name in NULLABLE]
    imputer = Imputer(strategy="median", inputCols=missing_inputs, outputCols=[name + "_filled" for name in missing_inputs])
    inputs = [f"{prefix}_{name}" + ("_filled" if name in NULLABLE else "") for name in MODEL_FEATURES]
    assemble = VectorAssembler(inputCols=inputs, outputCol=f"{prefix}_features", handleInvalid="error")
    classifier = RandomForestClassifier(
        labelCol="__label", featuresCol=f"{prefix}_features", predictionCol=f"{prefix}_prediction",
        probabilityCol=f"{prefix}_probability", rawPredictionCol=f"{prefix}_raw_prediction",
        weightCol="class_weight", numTrees=trees, maxDepth=depth, maxBins=32,
        minInstancesPerNode=2, featureSubsetStrategy="sqrt", seed=seed,
    )
    return Pipeline(stages=[prepare, imputer, assemble, classifier])


def type_labels(df, classes):
    lookup = F.create_map(*[item for index, label in enumerate(classes) for item in (F.lit(label), F.lit(float(index)))])
    return df.withColumn("__label", lookup[F.col("target_attack_type")])


def confusion_report(df, truth="truth", prediction="prediction", labels=None):
    cells = df.groupBy(truth, prediction).count().collect()
    matrix = {(str(row[truth]), str(row[prediction])): row["count"] for row in cells}
    labels = sorted(set(labels or []) | {name for pair in matrix for name in pair})
    per_class = {}
    for label in labels:
        tp = matrix.get((label, label), 0)
        support = sum(count for (actual, _), count in matrix.items() if actual == label)
        predicted = sum(count for (_, guessed), count in matrix.items() if guessed == label)
        precision, recall = tp / predicted if predicted else 0.0, tp / support if support else 0.0
        per_class[label] = {"support": support, "predicted": predicted, "precision": precision,
                            "recall": recall, "f1": 2 * precision * recall / (precision + recall) if precision + recall else 0.0,
                            "evaluated": support > 0}
    supported = [value for value in per_class.values() if value["support"]]
    return {"count": sum(matrix.values()), "per_class": per_class,
            "macro_f1_supported": sum(value["f1"] for value in supported) / len(supported) if supported else 0.0,
            "macro_f1_all_labels": sum(value["f1"] for value in per_class.values()) / len(per_class) if per_class else 0.0,
            "confusion_matrix": [{"truth": a, "prediction": b, "count": n} for (a, b), n in sorted(matrix.items())]}


def code_fingerprint():
    digest = hashlib.sha256(CONTRACT_PATH.read_bytes())
    for path in sorted(Path(__file__).parent.glob("*.py")):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")
