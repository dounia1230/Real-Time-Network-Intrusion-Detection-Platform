# Validation technique locale — 9 décembre 2026

La validation utilise l'échantillon local, pas le rejeu complet des 16 millions de flux.

| Contrôle | Résultat vérifié |
| --- | --- |
| Sources CSV | Dix fichiers officiels présents ; tailles contrôlées et manifeste SHA256 calculé |
| Échantillon | 32 928 lignes, dix jours, quinze labels, reservoir sampling déterministe |
| SOC généré | Ajout idempotent de 1 000 actifs et 2 000 incidents fictifs ; trois cycles de mutations CDC exécutés |
| Flux disponibles | 44 610 flux uniques et prédictions avant le test live |
| Airflow | `technical_stack_20261209_2` terminé `success` ; toutes les étapes métier réussies, watcher d'échec ignoré normalement |
| Modèle | `soc-intrusion@production`, version 2, deux Random Forest MLlib, 81 features |
| Tests d'ingestion | 31 réussis |
| Tests Silver | 4 réussis, y compris reprise/déduplication et actualisation des actifs |
| Tests ML | 3 réussis : purge temporelle/doublons, classes sans support, sauvegarde/inférence sans cibles et scoring idempotent |
| Test de rétention | Réussi : entrée non traitée protégée, dry run, expiration et ledger idempotents |
| Superset | Six requêtes de graphiques exécutées ; lecteur refusé en écriture de configuration (403) |
| MLflow | Lecture du modèle par `scoring` ; écriture d'alias SOC refusée (403) |
| SQL lecteur | SELECT autorisé ; INSERT et accès au schéma d'audit refusés ; aucune colonne de nom ou IP brute en restitution |
| Supervision | Huit panneaux Grafana ; Prometheus reçoit lag, qualité et compteurs de prédictions |
| Cube métier | Chaque grain conserve 44 610 flux, 13 749 alertes prédites et le même risque total |

Le DAG a révélé deux défauts d'intégration, corrigés : import Python Delta absent dans la
maintenance (remplacé par SQL Delta) et migration du schéma des prédictions Gold. La
publication/catalogue a été relancée dans le même DAG en conservant le candidat déjà
entraîné et évalué. Le watcher empêche qu'une reprise réussie masque un échec métier.

Le test temporel figé de 940 lignes contient **697 Benign et 243 Bot** :

| Mesure du modèle v2 | Valeur |
| --- | --- |
| F1 macro binaire | 0,984634 |
| F1 macro type, classes avec support | 0,987700 |
| F1 macro type, quinze labels inclus | 0,131693 |
| Faux positifs / Benign du test | 3 / 697 = 0,4304 % |
| Faux négatifs / attaques du test | 8 / 243 |

Les treize autres labels n'ont aucun support dans ce test. Leur performance est donc
**non évaluée**, malgré leur présence dans le train. Le résultat sur les classes avec
support doit toujours être lu avec le F1 incluant les classes sans support et leurs effectifs.
Ces chiffres concernent le jeu de laboratoire et ne garantissent pas un réseau réel.

Les preuves détaillées sont produites localement dans `artifacts/` par les scripts de
validation. Les exports des dashboards sont dans `dashboards/`, avec les secrets retirés.

## Mesure du chemin live après redémarrage

Le script `scripts/test-live.py` a envoyé 20 gabarits Benign/Bot avec l'heure actuelle,
après que le scoring a chargé son modèle. Les vingt lignes sont acceptées en Silver,
scorées une seule fois et publiées ; dix sont classées comme attaques. Le total final
est de **44 630 prédictions**, sans doublon dans le lot live.

| Délai observé sur ce lot local | Maximum |
| --- | --- |
| Ingestion → prédiction calculée | 213,65 s |
| Ingestion → prédictions écrites / fin du micro-batch de scoring | 231,63 s |
| Ingestion → disponibilité dans la restitution SQL | 334,09 s |

La dernière mesure inclut jusqu'à cinq secondes de scrutation du vérificateur et exclut
le rafraîchissement visuel du navigateur. Le test porte sur le premier lot après
redémarrage, sans autre entraînement ni test Spark en parallèle. Il n'établit pas un
profil de latence à chaud ou sous charge prolongée.

**L'exigence « quelques secondes » n'est pas atteinte sur ce poste.** Les principaux
travaux de performance restants sont le profilage des jobs Silver/GX, l'actualisation
incrémentale des snapshots Gold et de la restitution, et une nouvelle mesure sous charge.
La validation fonctionnelle de bout en bout ne doit pas être présentée comme une
validation de cette exigence de performance.
