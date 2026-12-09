"""Target-free inference shared by evaluation and Structured Streaming."""
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F


def infer(binary, attack, frame, classes, threshold):
    left = binary.transform(frame).select("flow_id", vector_to_array("binary_probability")[1].alias("attack_probability"))
    right = attack.transform(frame).select("flow_id", F.col("type_prediction").cast("int").alias("type_index"),
                                           F.array_max(vector_to_array("type_probability")).alias("type_confidence"))
    names = F.array(*[F.lit(name) for name in classes])
    return left.join(right, "flow_id").withColumns({
        "prediction_is_attack": (F.col("attack_probability") >= threshold).cast("int"),
        "prediction_attack_type": F.when(F.col("attack_probability") < threshold, "Benign").otherwise(F.element_at(names, F.col("type_index") + 1)),
    }).drop("type_index")
