FROM ghcr.io/mlflow/mlflow:v3.17.1
RUN python -m pip install --no-cache-dir 'mlflow[auth]==3.17.1' psycopg2-binary==2.9.11
COPY start.py /opt/start-mlflow.py
ENTRYPOINT ["python", "/opt/start-mlflow.py"]
