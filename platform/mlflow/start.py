import configparser
import os
from pathlib import Path
import subprocess


directory = Path("/mlflow")
directory.mkdir(exist_ok=True)
config = configparser.ConfigParser()
config["mlflow"] = {
    "default_permission": "READ", "database_uri": "sqlite:////mlflow/auth.db",
    "admin_username": "admin", "admin_password": os.environ["MLFLOW_AUTH_ADMIN_PASSWORD"],
    "authorization_function": "mlflow.server.auth:authenticate_request_basic_auth",
}
path = directory / "auth.ini"
with path.open("w") as handle:
    config.write(handle)
path.chmod(0o600)
os.environ["MLFLOW_AUTH_CONFIG_PATH"] = str(path)
command = ["mlflow", "server", "--app-name", "basic-auth", "--host", "0.0.0.0", "--port", "5000", "--workers", "1",
           "--backend-store-uri", "postgresql+psycopg2://postgres:" + os.environ["PLATFORM_DB_PASSWORD"] + "@platform-db:5432/mlflow",
           "--artifacts-destination", "/mlflow/artifacts", "--serve-artifacts",
           "--allowed-hosts", "mlflow:5000,localhost:5000,127.0.0.1:5000"]
raise SystemExit(subprocess.call(command))
