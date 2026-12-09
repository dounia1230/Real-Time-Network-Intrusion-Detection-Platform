"""CLI wrapper with the same database and authentication settings as standalone."""
import os
import subprocess
import sys
from urllib.parse import quote

os.environ['AIRFLOW__DATABASE__SQL_ALCHEMY_CONN'] = 'postgresql+psycopg2://postgres:' + quote(os.environ['PLATFORM_DB_PASSWORD'], safe='') + '@platform-db:5432/airflow'
os.environ['AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE'] = '/opt/airflow/local-passwords.json'
raise SystemExit(subprocess.call(['airflow', *sys.argv[1:]]))
