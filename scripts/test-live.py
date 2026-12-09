"""Measure actual Kafka-to-prediction and dashboard availability on a bounded lab pulse."""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


def query(statement):
    result = subprocess.run(['docker','compose','exec','-T','platform-db','psql','-U','postgres','-d','serving','-tAc',statement],
                            check=True,capture_output=True,text=True)
    return result.stdout.strip()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count',type=int,default=20)
    parser.add_argument('--timeout',type=int,default=900)
    args = parser.parse_args()
    if not 1 <= args.count <= 1000:
        parser.error('Use a bounded pulse of 1 to 1000 rows')
    started = datetime.now(timezone.utc).isoformat()
    # Compose progress uses stderr. Forward it as ordinary output so Windows
    # PowerShell does not turn successful progress messages into native errors.
    produced = subprocess.run(['docker','compose','--profile','demo','run','--rm','demo','demo-live.py','--count',str(args.count)],
                              stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    print(produced.stdout,flush=True)
    produced.check_returncode()
    # Timestamp is generated locally, not interpolated from user input.
    predicate = f"dataset_kind='simulated_live' AND ingested_at >= TIMESTAMPTZ '{started}'"
    deadline = time.monotonic()+args.timeout
    while time.monotonic()<deadline:
        count = int(query('SELECT count(*) FROM analytics.predictions WHERE '+predicate))
        if count >= args.count:
            result = json.loads(query('''SELECT json_build_object('flows',count(*),'unique_flows',count(DISTINCT flow_id),
                'model_version',max(model_version),'predicted_attacks',sum(prediction_is_attack),
                'prediction_ready_max_seconds',max(detection_delay_seconds),
                'prediction_ready_mean_seconds',avg(detection_delay_seconds),
                'dashboard_available_max_seconds',extract(epoch FROM clock_timestamp()-min(ingested_at)))
                FROM analytics.predictions WHERE '''+predicate))
            assert result['flows']==args.count and result['unique_flows']==args.count
            result.update({'test_started_at':started,'traffic_kind':'lab_templates_current_time',
                           'dashboard_observation_poll_seconds':5,'few_seconds_sla_met':result['dashboard_available_max_seconds']<=10})
            Path('artifacts').mkdir(exist_ok=True)
            Path('artifacts/live-verification.json').write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result,indent=2))
            break
        time.sleep(5)
    else:
        raise SystemExit(f'Live pipeline did not publish all {args.count} rows within {args.timeout} seconds; inspect Spark logs and quarantine.')
