# SaaS multi-tenant

Les deux jalons utilisent le dataset DoorDash ETA Prediction. [Provenance et adaptation](DATASET.md).

## Ouvrir le tableau de bord Next.js

Démarrer Docker Desktop, puis lancer depuis la racine du dépôt. Ajouter `-Build` sur un poste qui ne possède pas encore les images Spark et MinIO.

```powershell
.\run-dashboard.ps1
```

Ouvrir [l’application locale](http://localhost:3000) et choisir un tenant avec le mot de passe affiché dans le terminal. Les secrets locaux restent dans `jalon-2/.env` et `jalon-2/.env.dashboard`; conserver ces fichiers tant que leurs volumes Docker sont utilisés. Utiliser les boutons Action, Erreur et Accès pour générer un événement. La page affiche sa latence lorsqu’il apparaît dans la vue. La connexion détermine côté serveur quelles données le tenant peut consulter.

Les routes Next.js enregistrent l’activité et son message dans une seule transaction PostgreSQL. Le service outbox publie dans `saas-events` et marque les messages confirmés par Kafka. Une publication peut être répétée si le service s’arrête avant cette mise à jour. Spark dédoublonne par identifiant avec un watermark, écrit une transaction Delta par lot dans MinIO et actualise la vue lue par Next.js. Le rejeu des commandes DoorDash conserve le topic `orders`.

Le tableau présente les fenêtres de commandes, les compteurs d’activité, les alertes GraphFrames et les principaux sommets GraphX. Les valeurs historiques sont lues dans les exports calculés par le jalon 2. Les indicateurs d’activité sont actualisés automatiquement. Le [test de bout en bout](jalon-2/evidence/saas-end-to-end.json) vérifie trois catégories d’événements et l’isolation des sessions.

| Dossier | Contenu | Lancement depuis la racine |
|---|---|---|
| [`jalon-1/`](jalon-1/) | Parties 1 à 3, cluster, batch RDD et Spark SQL | `.\jalon-1\run.ps1 -Build` |
| [`jalon-2/`](jalon-2/) | Parties 4 à 6, streaming Kafka, Delta Lake, GraphFrames et GraphX | `.\jalon-2\run.ps1 -Build` |
| [`report/`](report/) | Rapport commun aux six parties (8 pages) et annexe des captures | [Rapport](report/rapport-projet.pdf), [annexe des preuves](report/annexe-preuves.pdf) |

Démarrer Docker Desktop avant de lancer un script. Au premier lancement, les scripts génèrent les fichiers `.env` locaux avec des secrets aléatoires, et la préparation télécharge le CSV Kaggle puis vérifie son SHA-256 ([détails](DATASET.md)) ; aucune donnée source n’est versionnée. Chaque jalon peut préparer ses données et démarrer ses services depuis son propre dossier. Après la première construction des images, retirer `-Build`. Le jalon 2 prépare ses données sans relancer les analyses batch du jalon 1. Son option `-SkipBatch` réutilise un historique déjà préparé dans `jalon-2/data/`.

Les deux dossiers utilisent le même projet Docker Compose `saas-jalon1`, les mêmes volumes et les mêmes ports. Lancer un seul jalon à la fois. Le lancement d’un jalon rattache le cluster à son dossier. Sur un poste déjà initialisé, utiliser les mêmes identifiants MinIO dans les deux fichiers `.env` locaux pour accéder au volume existant.

- Spark Master sur `http://localhost:8080` et History Server sur `http://localhost:18080`.
- JupyterLab sur `http://localhost:8888/lab` et MinIO sur `http://localhost:9001`. Les identifiants figurent dans le `.env` du jalon actif.
- Les notebooks, résultats et preuves sont dans les sous-dossiers `notebooks`, `results` et `evidence` de chaque jalon. `jalon-1/report/rapport-jalon1.pdf` documente l'exécution DoorDash du 14 novembre 2026. Ses captures Spark et MinIO ont été actualisées le 28 novembre et intégrées au PDF. Le binôme est Mohamed Ait kajate et Yasser El Yemni.

Pour rejouer le streaming manuellement, se placer dans `jalon-2` après la préparation. Dans deux terminaux, exécuter les commandes suivantes séparément.

```powershell
docker compose exec -T jupyter python3 src/run_streaming.py --run-id manuel-01
docker compose exec -T jupyter python3 src/producer.py --mode kafka --rate 20 --n 50000 --run-id manuel-01
```

Les preuves Kafka et Delta se trouvent dans `jalon-2/results/jalon2/`. La comparaison des graphes est dans `jalon-2/results/graph_validation.json`. Les contrôles batch sont dans `jalon-1/results/validation.json`.

## Préparer la soutenance

Le déroulé suit l’ordre du flux de données, en cinq étapes, pour environ 10 minutes.

1. **Contexte** : problème, architecture et dataset DoorDash avec ses champs adaptés (1 min 30).
2. **Batch, parties 1 à 3** : les deux workers, le DAG RDD, la comparaison RDD, DataFrame et Spark SQL (1 min 30).
3. **Streaming, parties 4 et 5** : Bronze, Silver et Gold, le watermark et la reprise sur checkpoint (2 min 30).
4. **Graphes, partie 6** : un motif GraphFrames, les degrés comparés avec GraphX et l’isolation des tenants (1 min 30).
5. **Restitution** : déclencher une activité dans Next.js et vérifier sa propagation et son tenant, puis les limites des données et des mesures, et la conclusion (3 min).

En cas d’incident Docker pendant la démonstration, s’appuyer sur les captures de l’annexe.

Les captures et preuves obligatoires sont réunies dans [`report/annexe-preuves.pdf`](report/annexe-preuves.pdf) ; leurs fichiers sources sont dans `jalon-1/evidence/`, `jalon-2/evidence/` et les dossiers `results/`. La correspondance entre chaque exigence du cahier des charges et sa preuve figure dans [CONFORMITE.md](CONFORMITE.md).

## Versions et dépendances

| Composant | Version |
|---|---|
| Apache Spark (Master + 2 Workers, standalone) | 3.5.6, image `apache/spark:3.5.6-python3` |
| Scala / Python / Java | 2.12 / 3.8.10 / OpenJDK 11.0.27 (image Spark) |
| Kafka (mode KRaft, 1 broker) | 3.9.1, topics `orders` (rejeu DoorDash) et `saas-events` (outbox du tableau de bord), 3 partitions chacun |
| Connecteur Spark–Kafka | `spark-sql-kafka-0-10_2.12:3.5.6`, `kafka-clients:3.4.1` |
| Delta Lake | `delta-spark_2.12:3.3.2` |
| GraphFrames | `graphframes-0.8.4-spark3.5-s_2.12` |
| Stockage S3A / MinIO | `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262`, MinIO RELEASE.2025-04-22T22-12-26Z |
| Tableau de bord | Next.js 16.4.6, PostgreSQL 16, KafkaJS 2.2.4 |

Les JAR sont téléchargés dans l’image par `jalon-*/docker/spark/Dockerfile` ; aucun `--packages` n’est nécessaire au lancement.

### Ajout de GraphFrames

Le JAR `graphframes-0.8.4-spark3.5-s_2.12.jar` (dépôt spark-packages) est copié dans `/opt/spark/jars/`, donc disponible pour le Driver et les Executors. Le même JAR est ajouté au `PYTHONPATH`, ce qui rend `from graphframes import GraphFrame` importable en PySpark. Sans l’image, l’équivalent est `--packages graphframes:graphframes:0.8.4-spark3.5-s_2.12`.

```powershell
docker compose exec -T jupyter python3 src/part6_graphframes.py
```

### Lancement du code GraphX (Scala)

`jalon-2/tools/run_graphx.sh` compile `src/GraphAnalysis.scala` avec le compilateur Scala 2.12 livré avec Spark, empaquette les classes en `artifacts/graphx.jar`, puis lance `spark-submit --class GraphAnalysis --master spark://spark-master:7077`. Le programme lit les exports Parquet de GraphFrames, construit un `Graph(verticesRDD, edgesRDD)` par tenant et calcule `degrees`, `connectedComponents` et `pageRank`.

```powershell
docker compose exec -T jupyter sh tools/run_graphx.sh
docker compose exec -T jupyter python3 src/validate_graphs.py
```

### Régénérer les documents

```powershell
python jalon-2/tools/build_full_report.py
python jalon-2/tools/build_annex.py
```

Ces scripts demandent `reportlab` sur le poste et relisent uniquement les résultats enregistrés.
