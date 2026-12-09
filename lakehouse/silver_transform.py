"""Normalisation Silver ; aucune IP brute ni nom de personne dans les sorties."""
import hashlib
import ipaddress
import json
import os
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F, types as T


QUALITY_DIR = Path(__file__).parent / "quality"
FLOW_COLUMNS = json.loads((QUALITY_DIR / "flow_columns.json").read_text(encoding="utf-8"))
ORIGIN = ["event_id", "topic", "partition", "offset", "bronze_ingested_at"]
ASSET_FIELDS = ["asset_id", "asset_hostname", "asset_role", "asset_owner_team",
                "asset_criticality", "asset_match_status"]
FLAGS = ["json_valid", "src_port_valid", "timestamp_valid", "src_ip_valid",
         "dst_ip_valid", "finite_numbers", "nonnegative_statistics"]


def get_salt():
    salt = os.getenv("IP_HASH_SALT", "")
    if len(salt) < 32:
        raise ValueError("IP_HASH_SALT doit contenir au moins 32 caractères ; lancer start-silver.ps1.")
    return salt


def lock_salt(root, salt):
    """Refuser une rotation silencieuse qui casserait les jointures et la déduplication."""
    fingerprint = hashlib.sha256(salt.encode()).hexdigest()
    directory = Path(root) / "silver"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "_salt_fingerprint"
    try:
        with path.open("x", encoding="utf-8") as handle:
            handle.write(fingerprint)
    except FileExistsError:
        if path.read_text(encoding="utf-8") != fingerprint:
            raise ValueError("Le secret IP a changé. Restaurer le secret ou reconstruire dans une nouvelle racine.")


def ip_metadata(text, salt):
    if text is None or not text.strip():
        return (None, None, False)
    try:
        ip = ipaddress.ip_address(text.strip())
    except ValueError:
        return (None, None, False)
    prefix = 24 if ip.version == 4 else 64
    subnet = str(ipaddress.ip_network(f"{ip}/{prefix}", strict=False))
    token = hashlib.sha256((salt + "|" + str(ip)).encode()).hexdigest()
    return (token, subnet, True)


def ip_udf(salt):
    schema = "hash string, subnet string, valid boolean"
    return F.udf(lambda text: ip_metadata(text, salt), schema)


def all_true(conditions):
    return reduce(lambda a, b: a & F.coalesce(b, F.lit(False)), conditions, F.lit(True))


def integer(value, data_type="int"):
    number = value.cast("double")
    return F.when(number == number.cast(data_type).cast("double"), number.cast(data_type))


def with_origin(df):
    return df.withColumn("event_id", F.sha2(F.to_json(F.struct("topic", "partition", "offset")), 256))


def normalize_flows(df, salt):
    raw = with_origin(df).withColumn("_raw", F.from_json("value", T.MapType(T.StringType(), T.StringType())))
    raw = raw.withColumn("_src", ip_udf(salt)(F.col("_raw")["Src IP"]))
    raw = raw.withColumn("_dst", ip_udf(salt)(F.col("_raw")["Dst IP"]))
    numeric = []
    finite = []
    positive = []
    for spec in FLOW_COLUMNS:
        value = F.col("_raw")[spec["source"]].cast("double")
        sentinel = (value == -1) if spec["nullable_sentinel"] else F.lit(False)
        typed = integer(F.col("_raw")[spec["source"]], "long") if spec["type"] == "long" else value
        numeric.append(F.when(~sentinel, typed).alias(spec["column"]))
        finite.append(sentinel | (typed.isNotNull() & ~F.isnan(value) & (F.abs(value) != float("inf"))))
        positive.append(sentinel | (value >= 0))

    source_file = F.col("_raw")["source_file"]
    event_time = F.try_to_timestamp(F.col("_raw")["event_time"])
    source_date = F.try_to_timestamp(
        F.regexp_extract(source_file, r"(\d{2}-\d{2}-\d{4})", 1), F.lit("dd-MM-yyyy")
    ).cast("date")
    src_port_raw = F.col("_raw")["Src Port"]
    src_port = integer(src_port_raw)
    label = F.trim(F.col("_raw")["Label"])
    label = F.when(F.lower(label) == "benign", "Benign").when(label == "Infilteration", "Infiltration").otherwise(label)
    cleaned = raw.select(
        *ORIGIN, *numeric,
        integer(F.col("_raw")["Dst Port"]).alias("dst_port"),
        integer(F.col("_raw")["Protocol"]).alias("protocol"),
        src_port.alias("src_port"), label.alias("label"), event_time.alias("event_time"),
        source_file.alias("source_file"),
        F.try_to_timestamp(F.col("_raw")["ingested_at"]).alias("ingested_at"),
        F.col("_src.hash").alias("src_ip_hash"), F.col("_src.subnet").alias("src_subnet"),
        F.col("_dst.hash").alias("dst_ip_hash"), F.col("_dst.subnet").alias("dst_subnet"),
        (F.col("_raw")["src_ip_synthetic"] == "true").alias("src_ip_synthetic"),
        F.col("_raw").isNotNull().alias("json_valid"),
        (src_port_raw.isNull() | src_port.between(0, 65535)).alias("src_port_valid"),
        (event_time.isNotNull() & (event_time.cast("date") == source_date)).alias("timestamp_valid"),
        F.col("_src.valid").alias("src_ip_valid"),
        (F.col("_raw")["Dst IP"].isNull() | F.col("_dst.valid")).alias("dst_ip_valid"),
        all_true(finite).alias("finite_numbers"),
        all_true(positive).alias("nonnegative_statistics"),
    )
    cleaned = cleaned.withColumns({name: F.coalesce(F.col(name), F.lit(False)) for name in FLAGS})
    identity = [spec["column"] for spec in FLOW_COLUMNS] + [
        "dst_port", "protocol", "src_port", "label", "event_time", "src_ip_hash", "dst_ip_hash"
    ]
    return cleaned.withColumn("flow_id", F.sha2(F.to_json(F.struct(*identity), {"ignoreNullFields": "false"}), 256))


def normalize_cdc(df, table, salt):
    if table == "assets":
        record = "asset_id int, hostname string, ip string, role string, owner_team string, criticality int, updated_at string"
        key = "asset_id"
    else:
        record = "incident_id int, asset_id int, attack_type string, severity string, status string, opened_at string, closed_at string"
        key = "incident_id"
    envelope = f"op string, before struct<{record}>, after struct<{record}>"
    parsed = with_origin(df).withColumn("_cdc", F.from_json("value", envelope))
    parsed = parsed.withColumn("_row", F.when(F.col("_cdc.op") == "d", F.col("_cdc.before")).otherwise(F.col("_cdc.after")))
    parsed = parsed.withColumn("is_deleted", F.col("_cdc.op") == "d")
    parsed = parsed.withColumn("_key", F.from_json("key", f"{key} int"))
    valid = F.col("_cdc.op").isin("r", "c", "u", "d")
    primary = F.coalesce(F.col(f"_row.{key}"), F.col(f"_key.{key}"))
    valid = valid & (primary > 0)
    if table == "assets":
        parsed = parsed.withColumn("_ip", ip_udf(salt)(F.col("_row.ip")))
        updated = F.try_to_timestamp("_row.updated_at")
        valid = valid & (F.col("is_deleted") | (
            F.col("_ip.valid") & F.col("_row.hostname").isNotNull()
            & F.col("_row.criticality").between(1, 4) & updated.isNotNull()
        ))
        fields = [primary.alias(key), F.col("_row.hostname").alias("hostname"),
                  F.col("_ip.hash").alias("ip_hash"), F.col("_ip.subnet").alias("subnet"),
                  F.col("_row.role").alias("role"), F.col("_row.owner_team").alias("owner_team"),
                  F.col("_row.criticality").alias("criticality"), updated.alias("updated_at")]
    else:
        opened = F.try_to_timestamp("_row.opened_at")
        closed = F.try_to_timestamp("_row.closed_at")
        valid = valid & (F.col("is_deleted") | (
            (F.col("_row.asset_id") > 0) & F.col("_row.attack_type").isNotNull()
            & F.col("_row.severity").isin("faible", "moyenne", "haute", "critique")
            & F.col("_row.status").isin("ouvert", "en cours", "clos") & opened.isNotNull()
            & (F.col("_row.closed_at").isNull() | (closed >= opened))
        ))
        fields = [primary.alias(key), *[F.col(f"_row.{name}").alias(name) for name in
                  ["asset_id", "attack_type", "severity", "status"]],
                  opened.alias("opened_at"), closed.alias("closed_at")]
    return parsed.select(*ORIGIN, *fields, "is_deleted", F.coalesce(valid, F.lit(False)).alias("cdc_valid"))


def enrich_flows(flows, assets):
    base = flows.drop(*ASSET_FIELDS).alias("f")
    active = F.broadcast(assets.filter(~F.col("is_deleted"))).alias("a")
    # Un actif ne peut avoir qu'une IP dans PostgreSQL (contrainte UNIQUE).
    return base.join(active, F.col("f.dst_ip_hash") == F.col("a.ip_hash"), "left").select(
        "f.*", F.col("a.asset_id").alias("asset_id"), F.col("a.hostname").alias("asset_hostname"),
        F.col("a.role").alias("asset_role"), F.col("a.owner_team").alias("asset_owner_team"),
        F.col("a.criticality").alias("asset_criticality"),
        F.when(F.col("f.dst_ip_hash").isNull(), "destination_absente")
        .when(F.col("a.asset_id").isNull(), "inconnu").otherwise("apparie").alias("asset_match_status"),
    )
