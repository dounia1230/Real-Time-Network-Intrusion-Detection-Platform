"""Prove unread raw data survives retention and processed expiry remains auditable."""
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from common import create_spark
from retention import expire_table


spark = create_spark('soc-retention-test')
try:
    with tempfile.TemporaryDirectory() as root:
        now = datetime.utcnow()
        data = spark.createDataFrame([('flows.raw',0,1,'{}','{}',now-timedelta(days=10)),
                                      ('flows.raw',0,2,'{}','{}',now)],
                                     'topic string,partition int,offset long,key string,value string,bronze_ingested_at timestamp')
        path = root+'/bronze/flows'
        data.write.format('delta').save(path)
        audit = data.filter('offset=2').select('topic','partition','offset')
        cutoff = now-timedelta(days=7)
        try:
            expire_table(spark,root,'flows',cutoff,True,audit)
        except RuntimeError as error:
            assert 'unprocessed' in str(error)
        else:
            raise AssertionError('Unread expired input was not protected')
        assert spark.read.format('delta').load(path).count()==2
        assert not Path(root+'/governance/expired_origins').exists()
        audit = data.select('topic','partition','offset')
        expire_table(spark,root,'flows',cutoff,False,audit)
        assert spark.read.format('delta').load(path).count()==2
        expire_table(spark,root,'flows',cutoff,True,audit)
        remaining = spark.read.format('delta').load(path).collect()
        assert len(remaining)==1 and remaining[0].offset==2
        ledger = spark.read.format('delta').load(root+'/governance/expired_origins')
        assert ledger.count()==1 and ledger.first().offset==1
        assert set(ledger.columns)=={'topic','partition','offset','table_name','entity_id'}
        expire_table(spark,root,'flows',cutoff,True,audit)
        assert spark.read.format('delta').load(root+'/governance/expired_origins').count()==1
    print('OK: unread input protected; dry run unchanged; processed raw expired; origin ledger preserved; retry idempotent.')
finally:
    spark.stop()
