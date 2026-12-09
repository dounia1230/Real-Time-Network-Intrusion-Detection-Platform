# Exploitation de la plateforme locale

La chaîne technique couvre Kafka/Debezium, Delta Bronze/Silver/Gold, Great Expectations,
deux Random Forest Spark MLlib, MLflow, scoring Structured Streaming, Airflow, Superset,
Prometheus/Grafana et OpenMetadata. Les services restent dans un seul Compose.
Le rapport, les diapositives et les fiches individuelles sont hors de ce périmètre.
Les [résultats de validation](validation.md) détaillent les tests, le périmètre du test ML
et la latence locale mesurée ; l'objectif de quelques secondes n'est pas encore atteint.

## Démarrage et reprise

Prévoir Docker Desktop avec environ 16 Go de RAM et Python 3.11 sur Windows.
Les scripts HTTP utilisent `requests` (`python -m pip install requests`).
Les traitements lourds s'exécutent séquentiellement ; le DAG met les streams au repos,
utilise leurs checkpoints, puis redémarre les services précédemment actifs.

```powershell
# Première installation : télécharger uniquement les dix CSV officiels (~6,7 Go).
python scripts/download-data.py
# Génère les secrets, construit les images, prépare/rejoue un échantillon et entraîne via Airflow.
.\scripts\start-platform.ps1 -PrepareData -Train

# Reprise avec les données et le modèle déjà enregistrés.
.\scripts\start-platform.ps1
# Reconstruire aussi les images après modification des dépendances/Dockerfiles :
.\scripts\start-platform.ps1 -Build
# Nouveau candidat et chaîne Airflow complète, en conservant les volumes.
.\scripts\start-platform.ps1 -Train
```

Le téléchargement utilise le bucket public [CSE-CIC-IDS2018](https://www.unb.ca/cic/datasets/ids-2018.html),
contrôle la taille et produit un manifeste SHA256. `--list-only` inspecte sans télécharger.
Ne jamais utiliser `docker compose down -v` pour une reprise : les offsets, modèles et bases
sont dans les volumes. Conserver aussi `.env`, notamment le sel IP.

L'échantillonnage parcourt les dix jours et effectue un reservoir sampling déterministe
par jour/classe : au plus 2 000 Benign et 1 000 attaques par classe/jour, graine 42.
Le manifeste documente les effectifs et empreintes. Le rejeu de cet échantillon utilise
exactement le producteur Kafka et le chemin Structured Streaming habituels.

## Interfaces et identités

Les ports publiés sont limités à la boucle locale. Les mots de passe sont dans `.env`,
générés par `scripts/init-platform-secrets.py`, jamais dans les exports.

| Service | Adresse | Comptes / variables de mot de passe |
| --- | --- | --- |
| Superset | http://localhost:8088/superset/dashboard/soc/ | `admin` / `SUPERSET_ADMIN_PASSWORD`, `soc` / `SUPERSET_SOC_PASSWORD`, `reader` / `SUPERSET_READER_PASSWORD` |
| Grafana | http://localhost:3001/d/soc-operations | `admin` / `GRAFANA_ADMIN_PASSWORD`, `soc` / `SOC_ANALYST_PASSWORD`, `reader` / `READER_PASSWORD` |
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD`, `reader` / `READER_PASSWORD` |
| MLflow | http://localhost:5000 | `admin` / `MLFLOW_ADMIN_PASSWORD`, `scoring` / `MLFLOW_READER_PASSWORD` |
| OpenMetadata | http://localhost:8585 | `admin@open-metadata.org` / `OPENMETADATA_ADMIN_PASSWORD`, `soc@open-metadata.org` / `OPENMETADATA_SOC_PASSWORD`, `reader@open-metadata.org` / `OPENMETADATA_READER_PASSWORD` |
| Prometheus | http://localhost:9090 | API locale de métriques sans données brutes |
| Kafka UI | http://localhost:8090 | Outil administrateur local : accès aux messages bruts |

Grafana utilise le port 3001 pour éviter le service déjà présent sur le port 3000.
Airflow emploie SimpleAuthManager pour ce déploiement local ; Docker socket lui donne
des droits administrateur sur Docker. Ce compte et les interfaces d'administration
ne doivent pas être exposés sur un réseau partagé.

## Modèle et interprétation des résultats

Les deux étapes sont des Random Forest Spark MLlib : Benign/attaque, puis type parmi
les attaques. Les poids sont calculés sur le train uniquement. Les 78 entrées numériques
du flux et les trois agrégats causaux par IP réelle sont autorisés. Les agrégats des IP
synthétiques restent nuls ; l'imputation est ajustée sur le train, avec constante zéro
si une colonne y est entièrement absente. Les identifiants, IP, sous-réseaux, dates et
cibles n'entrent jamais dans le vecteur d'inférence.

Le découpage global est temporel : train avant le 02/03/2018 12:00 UTC, validation à
partir de 12:05 et avant 14:00, test à partir de 14:05. Les doublons exacts de vecteur
restent dans leur première période. Les seuils sont choisis sur la validation ; chaque
candidat écrit son test une seule fois. Les modèles et les versions Delta sources sont figés.

Cette période de test ne contient que **Benign et Bot**. Les autres familles figurent
dans le train mais ne sont pas validées par ce test. Consulter les supports par classe,
la matrice de confusion et les F1 macro avec/sans classes sans support dans MLflow.
Un F1 élevé ici ne démontre pas la généralisation à toutes les familles ou à un réseau réel.
L'alias `soc-intrusion@production` désigne la version de démonstration locale ayant passé
le seuil de validation. Le scoring charge les versions binaires/type épinglées du bundle.
Après une promotion manuelle, redémarrer `spark-scoring` pour charger cette nouvelle version.

Le cube `cube` décrit les labels du dataset. `business_cube` décrit les prédictions,
avec nombre d'alertes et risque pondéré, aux grains minute/heure/jour. Le risque est
`probabilité × criticité × 25` pour les attaques ; une criticité inconnue prend 1 avec
un indicateur explicite. Les labels et les prédictions ont des colonnes distinctes.
Les faux positifs affichés par Superset concernent le **test temporel**, pas le train.

## Airflow et maintenance

Le DAG `soc_training` est déclenché manuellement pour maîtriser la charge locale :
pause → Bronze → Silver → contrôle qualité → rétention → Gold → entraînement →
évaluation → registre → scoring borné → publication → catalogue → reprise.
Le watcher conserve l'état d'échec du DAG même si la reprise des streams réussit.
Les logs de tâches contiennent les compteurs et erreurs, sans valeurs de secrets.

```powershell
docker compose --profile orchestration run --rm sync-code
docker compose exec -T airflow python /opt/airflow/cli.py dags trigger soc_training
docker compose exec -T airflow python /opt/airflow/cli.py dags list-import-errors
```

`sync-code` copie le code dans un volume partagé par les jobs Docker Airflow, sans `.env`.
Après une modification, synchroniser avant de lancer un DAG et attendre la fin du DAG
avant de remplacer ce snapshot. Les jobs utilisent leurs propres conteneurs et un volume
Delta partagé ; deux écrivains d'un même checkpoint ne doivent jamais fonctionner ensemble.

## Démonstration et contrôles

```powershell
# Base réaliste : 1 000 actifs et 2 000 incidents fictifs, ajout idempotent.
docker compose --profile demo run --rm demo generate-soc.py seed
# INSERT/UPDATE/DELETE CDC bornés ; --iterations 0 pour une démonstration continue.
docker compose --profile demo run --rm demo generate-soc.py mutate --iterations 3
# Gabarits Benign/Bot réhorodatés à maintenant, explicitement marqués simulation.
docker compose --profile demo run --rm demo demo-live.py --count 20

python -m pytest ingestion/tests -q
docker compose --profile ml run --rm ml-job /ml/test_pipeline.py
docker compose --profile ml run --rm ml-job /governance/test_retention.py
python scripts/check-platform.py --export
# Après le rattrapage des streams et hors entraînement/test lourd :
python scripts/test-live.py
```

Le contrôle HTTP exécute les six requêtes métier, vérifie les refus d'écriture du lecteur
et du compte de scoring, le catalogue et les métriques. Il écrit les preuves locales dans
`artifacts/platform-verification.json`. Les exports réels sont dans `dashboards/` ; l'export
Superset remplace le mot de passe PostgreSQL par `ENV_READER_PASSWORD` (à renseigner à l'import).
Le test ML vérifie la séparation temporelle, les classes sans support, le chargement des
modèles sauvegardés sans cible et l'idempotence du scoring après overwrite/delete.
Le test de rétention vérifie sur une racine temporaire le refus de perte d'entrées non
traitées, le dry run, la suppression des payloads expirés et la conservation des offsets.

Grafana montre le débit Bronze, les alertes live/s, les délais live, la qualité et le lag.
Le lag est calculé avec les offsets **committés dans les checkpoints Spark**, car Spark
ne maintient pas les offsets d'un groupe Kafka classique. Une reprise historique n'est
pas comptée comme une mesure de latence live. Les délais de bout en bout doivent être
mesurés sur le poste : les triggers seuls ne garantissent pas l'objectif de quelques secondes.

Les profils `scoring`, `dashboards`, `monitoring`, `orchestration`, `catalog` et `demo`
permettent de limiter les services actifs. Surveiller `docker stats`. La validation locale
emploie un échantillon ; elle ne remplace pas le test de charge des 16 millions de flux.

## Gouvernance

Voir [les règles techniques de gouvernance](governance.md) et
[le schéma de la chaîne](architecture.md). Les volumes locaux, le journal Kafka et `.env`
restent réservés à l'administrateur de la machine.
