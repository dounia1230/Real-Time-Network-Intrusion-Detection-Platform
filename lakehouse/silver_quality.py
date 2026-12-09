"""Suites GX sur Spark et localisation distribuée des rejets, sans collecter les lignes."""
import json

import great_expectations as gx
from great_expectations.data_context.types.base import (DataContextConfig, InMemoryStoreBackendDefaults,
                                                       ProgressBarsConfig)
from pyspark.sql import functions as F

from silver_transform import QUALITY_DIR


class QualityValidator:
    def __init__(self):
        self.context = gx.get_context(mode="ephemeral", project_config=DataContextConfig(
            analytics_enabled=False, store_backend_defaults=InMemoryStoreBackendDefaults(),
            progress_bars=ProgressBarsConfig(globally=False)
        ))
        source = self.context.data_sources.add_spark(name="silver", persist=False)
        self.definitions = {}
        self.rules = {}
        for table in ("flows", "assets", "incidents"):
            rules = json.loads((QUALITY_DIR / "flows.json").read_text(encoding="utf-8")) if table == "flows" else [
                {"id": "cdc_valid", "kind": "in_set", "column": "cdc_valid", "values": [True]}
            ]
            self.rules[table] = rules
            asset = source.add_dataframe_asset(name=table)
            batch = asset.add_batch_definition_whole_dataframe(name="micro_batch")
            suite = gx.ExpectationSuite(name=f"silver_{table}")
            for rule in rules:
                kwargs = {"column": rule["column"], "meta": {"rule_id": rule["id"]}}
                if rule["kind"] == "not_null":
                    expectation = gx.expectations.ExpectColumnValuesToNotBeNull(**kwargs)
                elif rule["kind"] == "between":
                    expectation = gx.expectations.ExpectColumnValuesToBeBetween(
                        **kwargs, min_value=rule["min"], max_value=rule["max"]
                    )
                else:
                    expectation = gx.expectations.ExpectColumnValuesToBeInSet(**kwargs, value_set=rule["values"])
                suite.add_expectation(expectation)
            suite = self.context.suites.add(suite)
            self.definitions[table] = self.context.validation_definitions.add(
                gx.ValidationDefinition(name=f"silver_{table}", data=batch, suite=suite)
            )

    def annotate(self, df, table):
        errors = []
        for rule in self.rules[table]:
            column = F.col(rule["column"])
            if rule["kind"] == "not_null":
                valid = column.isNotNull()
            elif rule["kind"] == "between":
                valid = column.isNull() | column.between(rule["min"], rule["max"])
            else:
                # Les attentes map GX ignorent les valeurs nulles ; les flags doivent
                # donc toujours être des booléens non nuls après normalisation.
                valid = column.isNull() | column.isin(rule["values"])
            errors.append(F.when(~valid, F.lit(rule["id"])))
        return df.withColumn("rejection_reasons", F.filter(F.array(*errors), lambda value: value.isNotNull()))

    def validate(self, df, table):
        result = self.definitions[table].run(
            batch_parameters={"dataframe": df},
            result_format={"result_format": "BASIC", "partial_unexpected_count": 0,
                           "return_unexpected_index_query": False},
        )
        counts = df.agg(*[
            F.sum(F.when(F.array_contains("rejection_reasons", rule["id"]), 1).otherwise(0)).alias(rule["id"])
            for rule in self.rules[table]
        ]).first().asDict()
        report = []
        for item in result.results:
            rule_id = item.expectation_config.meta["rule_id"]
            if item.exception_info and item.exception_info.get("raised_exception"):
                raise RuntimeError(f"Great Expectations n'a pas pu évaluer {table}/{rule_id}")
            unexpected = item.result.get("unexpected_count")
            if unexpected is None or unexpected != counts[rule_id]:
                raise RuntimeError(f"Désaccord GX / routage quarantaine pour {table}/{rule_id}")
            report.append({"rule": rule_id, "success": item.success, "unexpected_count": unexpected})
        if len(report) != len(self.rules[table]):
            raise RuntimeError("Suite GX incomplète")
        return json.dumps(report)
