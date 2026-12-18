# Conformité au cahier des charges

Chaque exigence du sujet est reliée au code qui la réalise et à la preuve enregistrée. Les pièces « A », « B » et « C » renvoient à [report/annexe-preuves.pdf](report/annexe-preuves.pdf).

## Écarts assumés, à présenter à l'oral

Le sujet décrit un flux `orders` de livraison (villes marocaines, montants en MAD, distances). Le projet le rejoue à partir du dataset public Kaggle DoorDash ([DATASET.md](DATASET.md)). Les adaptations suivantes en découlent :

- `city` désigne un marché anonymisé (`Market-N`), sans ville réelle identifiable.
- Les montants restent en USD (`amount_usd`), sans conversion fictive.
- `distance_km` et les coordonnées sont nulles. L'UDF `distance_band` est donc testée sur des cas limites séparés (1,99 / 2 / 5 / 5,01 km).
- La source ne contient ni `PICKED_UP` ni `CANCELLED`, d'où un taux d'annulation nul. Le calcul est vérifié séparément par `src/test_window_contracts.py`.
- Livreurs, clients, utilisateurs et rôles sont simulés, avec le préfixe `SIM-` et la provenance `simulated_RBAC`.
- `kafka-consumer-groups.sh --describe` ne montre aucun offset validé. Spark ne valide pas d'offsets dans Kafka. Sa position de reprise est celle de `checkpoints/.../offsets`, prouvée en B4.

## Partie 1 : cluster et positionnement

| Exigence | Réalisation | Preuve |
|---|---|---|
| Docker Compose : Kafka KRaft, Spark Master + 2 Workers, MinIO, Jupyter | `jalon-1/docker-compose.yml`, `jalon-2/docker-compose.yml` | A1, `evidence/compose-status.json` |
| Bucket `lake`, topic `orders` à 3 partitions | `jalon-1/src/bootstrap.py` | A2, `jalon-1/evidence/kafka-orders.txt` |
| SparkSession sur `spark://spark-master:7077` : version, master, appName, defaultParallelism | `jalon-1/src/part1_cluster.py` | `jalon-1/results/part1_cluster.json`, A1 |
| Rôles Driver, Executors, Cluster Manager, SparkContext ; deux limites de MapReduce | Rapport, partie 1 | rapport, § 3.2 et 3.3 |

## Partie 2 : SparkCore (RDD)

| Exigence | Réalisation | Preuve |
|---|---|---|
| `producer.py --mode file --n 50000`, copie dans `lake/bronze/history/` | `src/producer.py`, `src/bootstrap.py` | B2 (`bronze/history/orders_history.jsonl`) |
| `sc.textFile` + `json.loads`, filtre DELIVERED | `jalon-1/src/part2_rdd.py` | `results/part2_rdd.json` |
| CA par ville (`map` + `reduceByKey`), panier moyen en un passage | `reduceByKey(add_pair)` sur `(somme, nombre)` | Rapport § 4.1 |
| Top 5 restaurants (`takeOrdered`) | `part2_rdd.py` | Rapport § 4.1 |
| Lineage `toDebugString()`, transformations et actions | `results/part2_lineage.txt` | A4 |
| DAG Spark UI, nombre de stages, shuffle, tolérance aux pannes | `results/execution_metrics.json` | A3, rapport § 4.2 |

## Partie 3 : Spark SQL et DataFrames

| Exigence | Réalisation | Preuve |
|---|---|---|
| Schéma explicite `StructType`, sans inférence | `common.py` (`ORDER_SCHEMA`, `RESTAURANT_SCHEMA`), lecture `FAILFAST` | `jalon-1/src/part3_sql.py` |
| CA par ville en DataFrame puis en SQL (`createOrReplaceTempView`) | `part3_sql.py` (égalité vérifiée avec le RDD) | `results/part3_sql.json` |
| Jointure restaurants, CA par catégorie et par ville | `revenue_by_category` | `results/part3_sql.json` |
| UDF `distance_band` comparée à `when/otherwise` | Résultats égaux, mesures chronométrées | Rapport § 5.2 |
| Parquet `lake/silver/orders_history/` partitionné par `city` | `partitionBy("city")` | A8, B2 |
| `explain(True)` : plans logique, optimisé et physique | `results/part3_explain_join.txt` (BroadcastHashJoin) | A6, A7 |
| Comparaison RDD, DataFrame et Dataset, avec les temps mesurés | `benchmarks` | Rapport § 5.4 |

## Partie 4 : Structured Streaming depuis Kafka

| Exigence | Réalisation | Preuve |
|---|---|---|
| `producer.py --mode kafka --rate 20` | `src/producer.py` | `results/jalon2/restart-experiment.jsonl` (20 évén./s) |
| `readStream.format("kafka")` + `from_json` avec le schéma de la partie 3 | `jalon-2/src/streaming_pipeline.py` | |
| Sink console `append` | requête `raw_console` | B1 |
| Flux brut JSON vers `lake/bronze/orders_raw/`, checkpoint dédié | requête `bronze` | B2 |
| Comptage ville × statut, `complete`, en console | requête `counts_console` | B1 |
| Watermark de 10 min, exemple d'un événement en retard de 15 min | sonde tardive présente en Bronze, absente en Silver | B4 (`late_probe_in_silver=0`), rapport § 6.3 |
| Table infinie, micro-batch et continu, modes de sortie | Rapport § 6.1 | |

## Partie 5 : pipeline de production

| Exigence | Réalisation | Preuve |
|---|---|---|
| `dropDuplicates(["order_id","status"])` + watermark | `clean_stream()` | 20 doublons écartés (B4) |
| Jointure stream-static et `distance_band` | `clean_stream()` | |
| Silver Parquet `lake/silver/orders_clean/`, partitionné par `city` et `date` | requête `silver` | B2 |
| Fenêtres tumbling 10 min, sliding 10/5 min, session 5 min par `courier_id` | `start_gold()` | `results/jalon2/gold-sample.json`, `sliding-sample.json`, `sessions-sample.json` |
| Gold Delta `lake/gold/kpi_city_10min/`, relecture batch, `DESCRIBE HISTORY` | `src/demo_streaming.py`, `collect_jalon2.py` | B3 |
| Arrêt, producteur actif pendant 2 min, redémarrage au bon offset | `demo_streaming.py` | B4 (offsets/5 → offsets/11 ; 600 + 2400 = 3000) |
| Exactly-once ; absence de garantie avec le sink console | Rapport § 7.4 | |

## Partie 6 : GraphX et GraphFrames

| Exigence | Réalisation | Preuve |
|---|---|---|
| Sommets users, roles, resources ; arêtes HAS_ROLE, CAN_ACCESS, ACCESSED ; tenant_id, type, identifiants stables | `jalon-2/src/part6_graphframes.py` | C1 |
| `GraphFrame(vertices, edges)`, comptages par tenant, aucune relation inter-tenant | `validate()` + trois tests négatifs | C1, C4 |
| Motifs `find()` utilisateur → rôle → ressource, `inDegrees` / `outDegrees` | `part6_graphframes.py` | C2 |
| GraphX en Scala : VertexId Long, `Graph(...)`, degrees, connectedComponents, pageRank par tenant | `jalon-2/src/GraphAnalysis.scala`, `tools/run_graphx.sh` | C3 |
| Comparaison des degrés GraphX et GraphFrames, API et temps | `src/validate_graphs.py` | C4, rapport § 8.4 |
| Seuils explicites et liste motivée d'anomalies | rôles ≥ 3, CAN_ACCESS entrants ≥ 3, liens inter-tenant | `results/graphframes.json` (`anomalies`) |
| Exports `lake/gold/graph_analysis/` par tenant, visualisation, métriques Next.js | `partitionBy("tenant_id")`, `evidence/graph-subgraph.svg`, `dashboard/` | C5, C1 |
| Schémas, versions Spark / Scala / GraphFrames, ajout du package, lancement GraphX | [README.md](README.md#versions-et-dépendances), rapport § 8.1 et 10 | |

## Éléments à rendre (section 4.1)

| Élément | Emplacement |
|---|---|
| Dépôt Git : docker-compose, scripts PySpark 1 à 5, GraphFrames PySpark, GraphX Scala, README avec versions | https://github.com/MohamedAk123/SaaS-MultiTenant |
| Rapport PDF de 10 pages maximum | [report/rapport-projet.pdf](report/rapport-projet.pdf) (8 pages, plan numéroté et sommaire) |
| Captures et preuves obligatoires | [report/annexe-preuves.pdf](report/annexe-preuves.pdf) |
| Soutenance de 10 minutes | Déroulé dans [README.md](README.md#préparer-la-soutenance) |
