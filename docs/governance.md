# Règles techniques de gouvernance

| Ressource | Données | Accès / conservation |
| --- | --- | --- |
| PostgreSQL source | Noms fictifs et IP d'inventaire | Administrateur / CDC seulement ; aucun accès depuis les dashboards |
| Kafka / Bronze | JSON et provenance bruts | Administrateur Docker local ; Bronze expiré après 7 jours d'ingestion, lorsque la maintenance est exécutée |
| Silver | Types nettoyés, IP hachées salées, sous-réseaux lisibles | Jobs techniques ; aucun `owner_name`, `analyst` ou IP brute |
| Quarantaine | Provenance et raisons de rejet uniquement | Aucun JSON brut recopié |
| Gold / serving | Features, métriques, prédictions et criticité | Écriture `pipeline_writer`, lecture `soc_analyst` / `dashboard_reader` |
| OpenMetadata | Schémas, descriptions, propriétaires, tags et lignage | Administrateur, SOC DataSteward, lecteur DataConsumer ; aucune donnée échantillonnée ni connexion avec secret |

Les rôles Superset sont Admin, Alpha (SOC) et Gamma (lecteur), avec accès aux seuls
datasets de la base de restitution. La connexion des dashboards utilise un rôle SQL
en lecture seule. Grafana propose Admin, Editor et Viewer sur des métriques sans PII.
Le compte MLflow `scoring` peut lire les modèles SOC ; la modification des alias SOC
est refusée. L'ingénieur administre les sources et jobs via Docker/Airflow.

Les pseudonymes restent des données pseudonymisées. Le sel stable est conservé dans
`.env` et contrôlé par Silver ; changer silencieusement ce sel rendrait les jointures
historiques incohérentes. `.env.example` contient uniquement les noms des variables.
Les noms fictifs de Faker sont réservés à la démonstration.

La rétention compare `bronze_ingested_at` à la date de maintenance, jamais les dates de
capture 2018. Elle refuse de supprimer un événement sans trace d'un traitement Silver.
Un ledger sans payload conserve les offsets et clés numériques nécessaires aux contrôles
de couverture. Le DAG met les écrivains au repos avant cette opération. Le script utilise
un dry run par défaut ; `--apply` effectue les suppressions. Delta VACUUM conserve encore
7 jours de récupération : la suppression logique à J+7 n'est pas un effacement physique
immédiat. Silver/Gold n'ont pas de purge automatique dans cette démonstration.

Kafka conserve volontairement le journal pour le rejeu de validation. Sa conservation
infinie et les sauvegardes locales doivent être remplacées par une politique compatible
avec la finalité et la durée de rejeu avant un usage avec de vraies données personnelles.
La configuration locale n'est pas une attestation de conformité RGPD ni une configuration
de production : Kafka interne n'utilise pas TLS/SASL et l'hôte Docker reste une frontière
administrative, accessible seulement aux personnes habilitées.

La traçabilité comprend le lignage OpenMetadata Bronze → Silver → Gold, les versions
de modèle/dataset MLflow, les logs Airflow, le journal de publications
`serving.governance.access_log` et `/lakehouse/governance/job_access.jsonl` pour les débuts
de jobs Spark. Cette trace est au niveau des jobs et publications ; elle ne surveille
pas les lectures directes d'un administrateur sur le système de fichiers Docker.

Le traitement de démonstration a pour finalité l'évaluation pédagogique de la détection
d'intrusions, à partir du jeu public CSE-CIC-IDS2018 et d'un inventaire fictif. La collecte
réseau réelle n'est pas implémentée. Toute exploitation réelle nécessite un responsable
de traitement identifié, une base légale documentée, des durées effectives sur tous les
supports et une gestion des habilitations de l'infrastructure cible.
