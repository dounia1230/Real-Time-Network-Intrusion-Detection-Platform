"""Expose sanitized pipeline metrics, using Spark committed offsets for Kafka lag."""
import json
import os
import time
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Gauge, start_http_server

lag = Gauge('soc_kafka_lag', 'Broker high watermark minus Bronze committed next offset', ['topic'])
ingested = Gauge('soc_bronze_ingested_records_total', 'Committed Bronze Kafka offsets', ['topic'])
live_alerts = Gauge('soc_live_alerts_total', 'Cumulative scored live attacks for the active model')
rows = Gauge('soc_predictions', 'Published active predictions')
alerts = Gauge('soc_alerts', 'Published attack predictions')
delay = Gauge('soc_live_max_delay_seconds', 'Latest microbatch maximum live ingestion to scoring delay')
valid = Gauge('soc_quality_success_ratio', 'Accepted rows divided by received rows', ['table'])
fresh = Gauge('soc_publication_timestamp_seconds', 'Last coherent serving publication')
errors = Gauge('soc_exporter_source_up', 'Whether source collection succeeded', ['source'])
consumer = Consumer({'bootstrap.servers': 'kafka:9092', 'group.id': 'soc-metrics', 'enable.auto.commit': False})


def kafka_metrics():
    for table, topic in [('flows', 'flows.raw'), ('assets', 'soc.public.assets'), ('incidents', 'soc.public.incidents')]:
        root = Path('/lakehouse/checkpoints/bronze') / table
        commits = sorted((int(p.name) for p in (root / 'commits').glob('*') if p.name.isdigit()))
        if not commits:
            continue
        lines = (root / 'offsets' / str(commits[-1])).read_text().splitlines()
        offsets = json.loads(lines[-1]).get(topic, {})
        total = 0
        for partition, offset in offsets.items():
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, int(partition)), timeout=5)
            total += max(0, high - int(offset))
        lag.labels(topic).set(total)
        ingested.labels(topic).set(sum(int(value) for value in offsets.values()))


def serving_metrics():
    with psycopg2.connect(host='platform-db', dbname='serving', user='dashboard_reader', password=os.environ['READER_PASSWORD'], connect_timeout=5) as connection:
        with connection.cursor() as cursor:
            cursor.execute('SELECT count(*), count(*) FILTER (WHERE prediction_is_attack=1) FROM analytics.predictions')
            count, attacks = cursor.fetchone()
            rows.set(count)
            alerts.set(attacks)
            cursor.execute('SELECT table_name, success_rate FROM analytics.quality_metrics')
            for table, ratio in cursor:
                valid.labels(table).set(ratio or 0)
            cursor.execute('SELECT max(max_live_delay_seconds) FROM analytics.scoring_metrics WHERE live_scored>0')
            value = cursor.fetchone()[0]
            if value is not None:
                delay.set(value)
            cursor.execute('SELECT coalesce(sum(live_alerts),0) FROM analytics.scoring_metrics')
            live_alerts.set(cursor.fetchone()[0])
            cursor.execute('SELECT extract(epoch FROM published_at) FROM analytics.publication_state LIMIT 1')
            result = cursor.fetchone()
            if result:
                fresh.set(result[0])


if __name__ == '__main__':
    start_http_server(9108)
    while True:
        for name, collect in [('kafka', kafka_metrics), ('serving', serving_metrics)]:
            try:
                collect()
                errors.labels(name).set(1)
            except Exception as error:
                errors.labels(name).set(0)
                print(f'{name}: {type(error).__name__}', flush=True)
        time.sleep(10)
