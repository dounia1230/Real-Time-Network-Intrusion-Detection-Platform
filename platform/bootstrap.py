"""Initialize the MLflow read-only account and migrate local SOC credentials."""
import json
import os

import psycopg2
from psycopg2 import sql
import requests


def bootstrap():
    base = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    auth = ("admin", os.environ["MLFLOW_TRACKING_PASSWORD"])
    response = requests.get(base + "/api/2.0/mlflow/users/get", params={"username": "scoring"}, auth=auth, timeout=20)
    if response.status_code != 200:
        response = requests.post(base + "/api/2.0/mlflow/users/create", auth=auth,
                                 json={"username": "scoring", "password": os.environ["MLFLOW_READER_PASSWORD"]}, timeout=20)
        response.raise_for_status()
    # PostgreSQL's existing data volume is retained. Changing POSTGRES_PASSWORD
    # in Compose alone would not rotate the password of an existing database.
    try:
        connection = psycopg2.connect(host="postgres", dbname="soc", user="postgres", password=os.environ["SOC_DB_PASSWORD"])
    except psycopg2.OperationalError:
        connection = psycopg2.connect(host="postgres", dbname="soc", user="postgres", password="postgres")
    with connection, connection.cursor() as cursor:
        cursor.execute(sql.SQL("ALTER ROLE postgres PASSWORD {}").format(sql.Literal(os.environ["SOC_DB_PASSWORD"])))
    connection.close()
    current = requests.get("http://connect:8083/connectors/soc-postgres-connector/config", timeout=20)
    current.raise_for_status()
    config = current.json()
    config["database.password"] = os.environ["SOC_DB_PASSWORD"]
    response = requests.put("http://connect:8083/connectors/soc-postgres-connector/config", json=config, timeout=30)
    response.raise_for_status()
    print("MLflow scoring account and SOC credentials initialized; passwords not displayed.")


if __name__ == "__main__":
    bootstrap()
