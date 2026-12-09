"""Emit labelled lab templates at current time to measure warm pipeline latency."""
import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, default=20)
    parser.add_argument('--interval', type=float, default=0.2)
    args = parser.parse_args()
    templates = {}
    for path in sorted(Path('/data/representative').glob('*.csv')):
        with path.open() as source:
            for row in csv.DictReader(source):
                if row.get('Label') in ['Benign', 'Bot'] and row.get('Flow Byts/s','').lower() not in ['infinity','nan','inf']:
                    templates.setdefault(row['Label'], row)
                if len(templates) == 2:
                    break
        if len(templates) == 2:
            break
    if len(templates) != 2:
        raise SystemExit('Prepare the representative sample first')
    producer = Producer({'bootstrap.servers':'kafka:9092', 'enable.idempotence':True, 'acks':'all'})
    failures = []
    def delivered(error, message):
        if error:
            failures.append(str(error))
    for index in range(args.count):
        row = dict(templates[['Benign','Bot'][index % 2]])
        now = datetime.now(timezone.utc)
        row.update({'Timestamp':now.strftime('%d/%m/%Y %H:%M:%S'), 'event_time':now.replace(tzinfo=None).isoformat(),
                    'Src IP':f'192.0.2.{index % 200 + 1}', 'Dst IP':'172.31.69.25', 'src_ip_synthetic':True,
                    'source_file':'demo-live-'+now.strftime('%d-%m-%Y')+'.csv', 'ingested_at':now.isoformat(timespec='milliseconds')})
        producer.produce('flows.raw',key=row['Src IP'],value=json.dumps(row),on_delivery=delivered)
        producer.poll(0)
        time.sleep(args.interval)
    remaining = producer.flush(30)
    if remaining or failures:
        raise SystemExit(f'Delivery failed: pending={remaining}, errors={len(failures)}')
    print(json.dumps({'live_demo_sent':args.count,'source':'lab_templates_current_time','not_real_network_capture':True}))
