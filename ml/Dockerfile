FROM soc-spark:3.5.9-delta3.3.2
USER root
COPY requirements.txt /tmp/requirements-ml.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-ml.txt \
    && curl -fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar \
       -o /opt/spark/jars/postgresql-42.7.8.jar
USER spark
ENV PYTHONPATH=/app:/ml
