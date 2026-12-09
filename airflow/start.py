import json
import os
from pathlib import Path
import subprocess
from urllib.parse import quote


os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "postgresql+psycopg2://postgres:" + quote(os.environ["PLATFORM_DB_PASSWORD"], safe="") + "@platform-db:5432/airflow"
passwords = Path("/opt/airflow/local-passwords.json")
passwords.write_text(json.dumps({"admin": os.environ["AIRFLOW_ADMIN_PASSWORD"], "reader": os.environ["READER_PASSWORD"]}))
passwords.chmod(0o600)
os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"] = str(passwords)
raise SystemExit(subprocess.call(["airflow", "standalone"]))
