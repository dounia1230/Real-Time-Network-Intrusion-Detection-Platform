"""Create local platform credentials without displaying or replacing existing secrets."""
import base64
import secrets
from pathlib import Path


def initialize(path=Path(".env")):
    existing = path.read_text(encoding="utf-8-sig") if path.exists() else ""
    values = {}
    for line in existing.splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key] = value
    keys = ["IP_HASH_SALT", "PLATFORM_DB_PASSWORD", "SOC_DB_PASSWORD", "SERVING_WRITER_PASSWORD", "SOC_ANALYST_PASSWORD",
            "READER_PASSWORD", "MLFLOW_ADMIN_PASSWORD", "MLFLOW_READER_PASSWORD", "MLFLOW_FLASK_SERVER_SECRET_KEY",
            "SUPERSET_SECRET_KEY", "SUPERSET_ADMIN_PASSWORD", "SUPERSET_SOC_PASSWORD", "SUPERSET_READER_PASSWORD",
            "GRAFANA_ADMIN_PASSWORD", "AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_API_SECRET_KEY", "OPENMETADATA_ADMIN_PASSWORD",
            "OPENMETADATA_SOC_PASSWORD", "OPENMETADATA_READER_PASSWORD"]
    additions = []
    for key in keys:
        if not values.get(key):
            additions.append(f"{key}={secrets.token_hex(24)}Aa1!")
    if not values.get("AIRFLOW_FERNET_KEY"):
        additions.append("AIRFLOW_FERNET_KEY=" + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())
    if additions:
        path.write_text(existing.rstrip() + "\n" + "\n".join(additions) + "\n", encoding="utf-8")
    print(f"Local credentials initialized: {len(additions)} new values; .env contents not displayed.")


if __name__ == "__main__":
    initialize()
