"""Expire processed raw Bronze payloads by ingestion time; default is a dry run.

Run with all streaming writers paused. The minimal origin ledger retains only
topic/partition/offset and the numeric CDC primary key for coverage validation.
Delta VACUUM keeps seven extra days of recovery history (logical expiry != erasure).
"""
import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from common import LAKEHOUSE_ROOT, TABLES, create_spark


def expire_table(spark, root, name, cutoff, apply, audit):
    path = f'{root}/bronze/{name}'
    expired = spark.read.format('delta').load(path).filter(F.col('bronze_ingested_at') < F.lit(cutoff))
    if expired.select('topic', 'partition', 'offset').join(audit.select('topic', 'partition', 'offset'), ['topic', 'partition', 'offset'], 'left_anti').limit(1).count():
        raise RuntimeError('Retention refused: unprocessed Bronze records would be lost')
    count = expired.count()
    print(json.dumps({'table': name, 'expired_rows': count, 'apply': apply, 'cutoff': str(cutoff)}), flush=True)
    if not apply or not count:
        return
    key = {'assets': 'asset_id', 'incidents': 'incident_id'}.get(name)
    entity = F.coalesce(F.get_json_object('value', f'$.after.{key}'), F.get_json_object('value', f'$.before.{key}'),
                        F.get_json_object('key', f'$.{key}')).cast('int') if key else F.lit(None).cast('int')
    ledger = expired.select('topic', 'partition', 'offset', F.lit(name).alias('table_name'), entity.alias('entity_id'))
    target = f'{root}/governance/expired_origins'
    if not Path(target, '_delta_log').exists():
        ledger.limit(0).write.format('delta').save(target)
    ledger.createOrReplaceTempView('soc_expired')
    spark.sql(f'''MERGE INTO delta.`{target}` t USING soc_expired s
        ON t.topic=s.topic AND t.partition=s.partition AND t.offset=s.offset
        WHEN NOT MATCHED THEN INSERT *''')
    spark.sql(f"DELETE FROM delta.`{path}` WHERE bronze_ingested_at < TIMESTAMP '{cutoff.isoformat(sep=' ')}'")
    spark.sql(f'VACUUM delta.`{path}` RETAIN 168 HOURS')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--days', type=int, default=7)
    args = parser.parse_args()
    if args.days < 7:
        parser.error('At least seven days of raw retention is required')
    spark = create_spark('soc-retention')
    try:
        cutoff = spark.sql(f'SELECT current_timestamp() - INTERVAL {args.days} DAYS AS cutoff').first().cutoff
        audit = spark.read.format('delta').load(f'{LAKEHOUSE_ROOT}/silver/quality_events')
        for name in TABLES:
            expire_table(spark, LAKEHOUSE_ROOT, name, cutoff, args.apply, audit)
        # Quarantine stores only sanitized audit fields and reasons, no raw payload.
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
