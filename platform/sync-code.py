"""Copy an explicit source snapshot into the named volume used by Airflow job containers."""
import hashlib
import json
from pathlib import Path
import shutil


digest = hashlib.sha256()
for name in ("lakehouse", "ml", "serving", "governance"):
    source = Path("/source") / name
    target = Path("/code") / name
    shutil.copytree(source, target, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    for path in sorted(source.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            digest.update(str(path.relative_to(source)).encode())
            digest.update(path.read_bytes())
Path("/code/source-manifest.json").write_text(json.dumps({"source_sha256": digest.hexdigest()}))
print("Pipeline code snapshot synchronized.")
