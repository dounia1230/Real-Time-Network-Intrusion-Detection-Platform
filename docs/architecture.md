# Chaîne technique

```mermaid
flowchart LR
 CSV[CSV CSE-CIC-IDS2018] --> Replay[Producteur de rejeu]
 PG[PostgreSQL SOC] --> CDC[Debezium]
 Replay --> Kafka
 CDC --> Kafka
 Kafka --> Bronze[Delta Bronze]
 Bronze --> GX[Silver / Great Expectations]
 GX --> Silver[Delta Silver pseudonymisé]
 Silver --> Gold[Gold cube / features causales]
 Gold --> Train[Deux Random Forest MLlib]
 Train --> Eval[Validation puis test temporels]
 Eval --> Registry[MLflow / alias production]
 Registry --> Score[Scoring Structured Streaming]
 Gold --> Score
 Score --> Business[Delta prédictions / alertes / cube métier]
 Business --> Serving[PostgreSQL serving]
 Serving --> Superset
 Serving --> Metrics[Exporteur de métriques]
 Kafka --> Metrics
 Metrics --> Prometheus --> Grafana
 Bronze -. schémas .-> Catalog[OpenMetadata / lignage / tags]
 Silver -. schémas .-> Catalog
 Gold -. schémas .-> Catalog
 Airflow -. orchestre .-> Train
 Airflow -. orchestre .-> GX
 Airflow -. orchestre .-> Gold
 Airflow -. publie .-> Catalog
```

Kafka est le journal de référence. Les requêtes `availableNow` des tâches Airflow et le
streaming continu utilisent les mêmes fonctions, formats Delta et checkpoints.
Le catalogue stocke des métadonnées ; Superset interroge des snapshots SQL assainis.
La publication SQL est transactionnelle et attend des checkpoints Gold/scoring committés.
Les labels servent à évaluer les prédictions ; ils n'entrent pas dans les modèles.
