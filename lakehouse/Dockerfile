FROM spark:3.5.9-python3

USER root
RUN mkdir -p /lakehouse /opt/spark/ivy && chown -R spark:spark /lakehouse /opt/spark/ivy
COPY ivysettings.xml /opt/spark/ivysettings.xml

# Résolution à la construction : aucun téléchargement Maven au démarrage des jobs.
USER spark
RUN echo 'print("Connecteurs Kafka et Delta disponibles")' > /tmp/resolve.py \
    && /opt/spark/bin/spark-submit \
        --conf spark.jars.ivy=/opt/spark/ivy \
        --conf spark.jars.ivySettings=/opt/spark/ivysettings.xml \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,io.delta:delta-spark_2.12:3.3.2 \
        /tmp/resolve.py

USER root
RUN cp /opt/spark/ivy/jars/*.jar /opt/spark/jars/ \
    && rm -rf /opt/spark/ivy /tmp/resolve.py
USER spark
WORKDIR /app
ENTRYPOINT ["/bin/sh", "/app/run-spark.sh"]
CMD ["/app/bronze.py"]
