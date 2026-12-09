# Network Intrusion Detection Platform

A local SOC analytics platform built around **Kafka, Spark Structured Streaming and Delta Lake**. It replays labelled network traffic from CSE-CIC-IDS2018, combines it with a simulated asset inventory, and detects and classifies attacks using Spark MLlib.

## How it works

```text
Network CSVs --> Python replay ---------> Kafka --> Bronze --> Silver --> Gold
SOC PostgreSQL --> Debezium CDC --------^                     |          |
                                                Great Expectations    MLlib + MLflow
                                                                        |
                                                          Predictions and alerts
                                                                        |
                                                        PostgreSQL --> Superset
```

Kafka is the reference event log. Historical replays and continuous processing use the same streaming jobs and checkpoints.

## Main features

- **Ingestion:** configurable traffic replay and PostgreSQL change capture for assets and incidents.
- **Lakehouse:** raw Bronze events, cleaned and deduplicated Silver tables, and Gold features and analytics.
- **Data quality:** Great Expectations checks, rejected-event quarantine and quality metrics.
- **Detection:** two Random Forest stages for benign/attack classification and attack type, with temporal evaluation and versioned models in MLflow.
- **Orchestration and dashboards:** Airflow runs the pipeline; Superset displays alerts and asset risk; Prometheus and Grafana monitor lag, throughput and quality.
- **Governance:** salted IP hashes, restricted dashboard access, processed-data retention and OpenMetadata lineage.

## Run locally

Requires **Docker Desktop with about 16 GB RAM**, **Python 3.11** and **PowerShell**. The dataset download is approximately 6.7 GB; training uses a reproducible sample covering all ten capture days.

```powershell
python -m pip install requests
python scripts/download-data.py
.\scripts\start-platform.ps1 -PrepareData -Train
```

To restart with existing data and models:

```powershell
.\scripts\start-platform.ps1
```

Startup generates credentials in the local `.env` file. Keep this file and the Docker volumes for restarts. Raw datasets, secrets and local runtime artifacts are excluded from Git.

## Interfaces

| Service | Local address |
| --- | --- |
| Superset | http://localhost:8088/superset/dashboard/soc/ |
| Grafana | http://localhost:3001/d/soc-operations |
| Airflow | http://localhost:8080 |
| MLflow | http://localhost:5000 |
| OpenMetadata | http://localhost:8585 |

Account names and credential variables are listed in the [operations guide](docs/operations.md).

## Validation and limitations

The local validation includes **39 passing tests**, a completed Airflow workflow, and an end-to-end check of 20 simulated live flows without duplicate predictions. Binary macro F1 is **0.985**, but the temporal test covers **Benign and Bot only**.

The seconds-level latency target is **not yet met**: the first live batch after restart took up to **334 seconds** to reach SQL restitution. Results on this laboratory dataset do not establish performance on a real network or on the full dataset.

See [setup and operations](docs/operations.md), [architecture](docs/architecture.md), [validation results](docs/validation.md) and [governance](docs/governance.md).

Dataset: [CSE-CIC-IDS2018, University of New Brunswick / CSE](https://www.unb.ca/cic/datasets/ids-2018.html).
