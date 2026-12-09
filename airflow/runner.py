"""Run one bounded Docker job at a time from the Airflow operator container."""
import os
import uuid

import docker


PROJECT = os.getenv("SOC_PROJECT", "soc")
MANAGED = ("spark-bronze", "spark-silver", "spark-gold", "spark-scoring", "serving-publisher")


def pause_services():
    client = docker.from_env()
    paused = []
    try:
        for service in reversed(MANAGED):
            for container in client.containers.list(filters={"label": [f"com.docker.compose.project={PROJECT}", f"com.docker.compose.service={service}"]}):
                paused.append(container.id)
                container.stop(timeout=60)
    except Exception:
        resume_services(paused)
        raise
    return paused


def resume_services(container_ids):
    client = docker.from_env()
    # The original list is reverse dependency order.
    failures = []
    for identifier in reversed(container_ids or []):
        try:
            container = client.containers.get(identifier)
            if container.status != "running":
                container.start()
        except Exception:
            failures.append(identifier[:12])
    if failures:
        raise RuntimeError("Unable to resume containers: " + ", ".join(failures))


def run_job(script, arguments=(), kind="ml"):
    images = {"ml": "soc-spark-ml:3.5.9-mlflow3.17.1", "silver": "soc-spark-silver:3.5.9-gx1.25.0",
              "base": "soc-spark:3.5.9-delta3.3.2"}
    if kind not in images or not script.startswith(("lakehouse/", "ml/", "serving/", "governance/")) or ".." in script:
        raise ValueError("Unsupported pipeline job")
    environment = {"PYTHONPATH": "/code/lakehouse:/code/ml:/code/serving:/code/governance",
                   "LAKEHOUSE_ROOT": "/lakehouse", "GOLD_RUN": "default", "PYTHONUNBUFFERED": "1",
                   "BOOTSTRAP_SERVERS": "kafka:9092", "SPARK_DRIVER_MEMORY": "2g" if kind == "ml" else "1g",
                   "MLFLOW_TRACKING_URI": "http://mlflow:5000", "MLFLOW_TRACKING_USERNAME": "admin",
                   "MLFLOW_TRACKING_PASSWORD": os.environ["MLFLOW_ADMIN_PASSWORD"],
                   "SERVING_WRITER_PASSWORD": os.environ["SERVING_WRITER_PASSWORD"],
                   "IP_HASH_SALT": os.environ["IP_HASH_SALT"], "GIT_PYTHON_REFRESH": "quiet",
                   "MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR": "false", "GX_ANALYTICS_ENABLED": "false",
                   "OPENMETADATA_ADMIN_PASSWORD": os.environ["OPENMETADATA_ADMIN_PASSWORD"]}
    client = docker.from_env()
    container = client.containers.run(images[kind], [f"/code/{script}", *arguments],
        entrypoint=["/bin/sh", "/code/lakehouse/run-spark.sh"],
        name=f"soc-dag-job-{uuid.uuid4().hex[:12]}", detach=True,
        network=f"{PROJECT}_default", environment=environment,
        volumes={f"{PROJECT}_pipeline-code": {"bind": "/code", "mode": "ro"},
                 f"{PROJECT}_lakehouse-data": {"bind": "/lakehouse", "mode": "rw"}})
    try:
        for line in container.logs(stream=True, follow=True):
            print(line.decode("utf-8", errors="replace").rstrip(), flush=True)
        result = container.wait()
        if result["StatusCode"]:
            raise RuntimeError(f"Pipeline job {script} failed with exit code {result['StatusCode']}")
    finally:
        container.remove(force=True)
