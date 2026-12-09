FROM apache/superset:5.0.0
USER root
RUN . /app/.venv/bin/activate && uv pip install psycopg2-binary==2.9.11
USER superset
ENV SUPERSET_CONFIG_PATH=/app/local/superset_config.py
CMD ["/bin/sh", "/app/local/start.sh"]
