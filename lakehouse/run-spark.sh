#!/bin/sh
set -eu
rm -f /tmp/scoring-ready
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 \
  --conf spark.driver.host=127.0.0.1 \
  --conf spark.driver.bindAddress=0.0.0.0 \
  "$@"
