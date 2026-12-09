"""Bounded, reproducible reservoirs per capture day and label from the original CSVs."""
import argparse
import hashlib
import json
import random
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path


def prepare(source, destination, benign_cap, attack_cap, seed):
    destination.mkdir(parents=True, exist_ok=True)
    manifest = {"seed": seed, "benign_per_day": benign_cap, "attack_per_class_day": attack_cap, "files": []}
    for path in sorted(source.glob("*.csv")):
        rng = random.Random(f"{seed}:{path.name}")
        seen, reservoirs, times = Counter(), defaultdict(list), {}
        digest = hashlib.sha256()
        with path.open("rb", buffering=1 << 20) as handle:
            header = handle.readline()
            digest.update(header)
            columns = header.decode("utf-8-sig").strip().split(",")
            timestamp_index = columns.index("Timestamp")
            count_columns = len(columns)
            for raw in handle:
                digest.update(raw)
                values = raw.rstrip(b"\r\n").split(b",")
                if len(values) != count_columns:
                    continue
                label = values[-1].decode("utf-8", errors="replace").strip()
                if label == "Label":
                    continue
                seen[label] += 1
                limit = benign_cap if label.lower() == "benign" else attack_cap
                pool = reservoirs[label]
                if len(pool) < limit:
                    pool.append(raw)
                else:
                    index = rng.randrange(seen[label])
                    if index < limit:
                        pool[index] = raw
            for label, pool in reservoirs.items():
                parsed = []
                for raw in pool:
                    try:
                        value = raw.decode().strip().split(",")[timestamp_index]
                        timestamp = datetime.strptime(value, "%d/%m/%Y %H:%M:%S")
                        if timestamp.hour < 8:
                            timestamp += timedelta(hours=12)
                        parsed.append(timestamp.isoformat())
                    except (ValueError, UnicodeDecodeError):
                        continue
                times[label] = {"min": min(parsed) if parsed else None, "max": max(parsed) if parsed else None}
        output = destination / path.name
        with output.open("wb") as handle:
            handle.write(header)
            for label in sorted(reservoirs):
                handle.writelines(reservoirs[label])
        item = {"file": path.name, "source_sha256": digest.hexdigest(), "source_bytes": path.stat().st_size,
                "source_counts": dict(seen), "sample_counts": {key: len(value) for key, value in reservoirs.items()},
                "sample_time_ranges": times, "sample_sha256": hashlib.sha256(output.read_bytes()).hexdigest()}
        manifest["files"].append(item)
        print(json.dumps({"file": path.name, "sample_counts": item["sample_counts"]}), flush=True)
    if not manifest["files"]:
        raise ValueError("No source CSVs found")
    (destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path, default=Path("data/representative"))
    parser.add_argument("--benign-per-day", type=int, default=2000)
    parser.add_argument("--attack-per-class-day", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if min(args.benign_per_day, args.attack_per_class_day) < 1:
        parser.error("Sample limits must be positive")
    prepare(args.source, args.output, args.benign_per_day, args.attack_per_class_day, args.seed)
