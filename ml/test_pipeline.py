"""Small Spark regression checks for temporal leakage, target-free inference and CDC scoring."""
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from common import create_spark
from common_ml import MODEL_FEATURES, NULLABLE, confusion_report, forest_pipeline, temporal_splits, type_labels, weighted
from inference import infer
from score import ScoringProcessor


class MLTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark('soc-ml-tests')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def rows(self, specifications):
        records = []
        for identifier, moment, value, label in specifications:
            records.append((identifier, datetime.fromisoformat(moment), 'sample.csv', datetime.now(timezone.utc),
                            int(label != 'Benign'), label, *[float(value) if name not in NULLABLE else None for name in MODEL_FEATURES]))
        schema = 'flow_id string,event_time timestamp,source_file string,ingested_at timestamp,target_is_attack int,target_attack_type string,' + ','.join(name+' double' for name in MODEL_FEATURES)
        return self.spark.createDataFrame(records,schema)

    def test_temporal_gap_and_duplicate_vectors(self):
        data = self.rows([('a','2018-03-02T11:00:00',1,'Benign'),('duplicate','2018-03-02T15:00:00',1,'Benign'),
                          ('gap1','2018-03-02T12:04:59',2,'Bot'),('val','2018-03-02T12:05:00',3,'Bot'),
                          ('gap2','2018-03-02T14:04:59',4,'Bot'),('test','2018-03-02T14:05:00',5,'Bot')])
        splits = temporal_splits(data)
        self.assertEqual({name:{row.flow_id for row in frame.select('flow_id').collect()} for name,frame in splits.items()},
                         {'train':{'a'},'validation':{'val'},'test':{'test'}})

    def test_unsupported_classes_are_explicit(self):
        frame = self.spark.createDataFrame([('Benign','Benign'),('Bot','Bot'),('Bot','Benign')],['truth','prediction'])
        report = confusion_report(frame,labels=['Benign','Bot','SQL Injection'])
        self.assertFalse(report['per_class']['SQL Injection']['evaluated'])
        self.assertGreater(report['macro_f1_supported'],report['macro_f1_all_labels'])
        self.assertEqual(report['per_class']['Bot']['recall'],0.5)

    def test_saved_models_and_idempotent_scoring(self):
        data = self.rows([(f'f{i}','2018-03-02T10:00:00',i+1,['Benign','Bot','DoS'][i%3]) for i in range(30)]).cache()
        binary_train = weighted(data.withColumn('__label',F.col('target_is_attack').cast('double')))
        binary = forest_pipeline(binary_train,'binary',trees=3,depth=3).fit(binary_train)
        type_train = weighted(type_labels(data.filter('target_is_attack=1'),['Bot','DoS']))
        attack = forest_pipeline(type_train,'type',trees=3,depth=3).fit(type_train)
        with tempfile.TemporaryDirectory() as directory:
            binary.write().save(directory+'/binary')
            restored = PipelineModel.load(directory+'/binary')
            inputs = data.drop('target_is_attack','target_attack_type')
            expected = infer(binary,attack,inputs,['Bot','DoS'],0.5).orderBy('flow_id').collect()
            actual = infer(restored,attack,inputs,['Bot','DoS'],0.5).orderBy('flow_id').collect()
            self.assertEqual(expected,actual)
            self.assertEqual(len(actual),30)
            processor = ScoringProcessor(self.spark,directory,'test',{'features':MODEL_FEATURES,'classes':['Bot','DoS'],'threshold':0.5},restored,attack)
            def change(frame,version,kind):
                return frame.withColumns({'_commit_version':F.lit(version).cast('long'),'_change_type':F.lit(kind),
                                          '_commit_timestamp':F.current_timestamp()})
            first = change(data,1,'insert')
            processor(first,0)
            before = self.spark.read.format('delta').load(processor.path('predictions')).select('flow_id','scored_at').collect()
            processor(first,0)
            # Gold overwrite emits both images; the insert must win the same-version tie.
            overwrite = change(data,2,'delete').unionByName(change(data,2,'insert'))
            processor(overwrite,1)
            state = self.spark.read.format('delta').load(processor.path('predictions'))
            self.assertEqual(state.filter('NOT _deleted').count(),30)
            self.assertEqual(set(map(tuple,before)),set(map(tuple,state.select('flow_id','scored_at').collect())))
            metrics = self.spark.read.format('delta').load(processor.path('metrics'))
            self.assertEqual(metrics.count(),2)
            self.assertEqual(metrics.filter('batch_id=1').first().scored,0)
            processor(change(data.filter("flow_id='f0'"),3,'delete'),2)
            self.assertEqual(self.spark.read.format('delta').load(processor.path('predictions')).filter('NOT _deleted').count(),29)
        data.unpersist()


if __name__ == '__main__':
    unittest.main(verbosity=2)
