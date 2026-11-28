# Jalon 1 | Cluster et analyses batch

Écosystème Big Data 2 - EMSI - Année universitaire 2026/2027

Binôme
Mohamed Ait kajate et Yasser El Yemni

Parties 1, 2 et 3 - Échéance du 29 novembre 2026. Rapport actualisé le 28 novembre 2026 à partir des résultats enregistrés le 14 novembre 2026 (UTC).

## Partie 1 - Déploiement et positionnement

Docker Compose déploie Kafka en mode KRaft, Spark Master et deux Workers, MinIO et Jupyter. Le History Server permet de consulter les applications terminées. La SparkSession se connecte à spark://spark-master:7077.

| Composant | Rôle dans ce déploiement |
| --- | --- |
| Driver | Programme lancé dans Jupyter, construit les plans et coordonne les tâches. |
| SparkContext | Connexion au cluster, point d'entrée des RDD et planification des jobs. |
| Cluster Manager | Le Master standalone alloue les ressources. Les Workers lancent les Executors. |
| Executors | Exécutent les tâches sur les partitions, les échanges et le stockage des données persistées. |

Les chaînes MapReduce matérialisent souvent leurs intermédiaires sur disque. Spark permet leur réutilisation en mémoire pour les analyses successives. Les coûts de lancement des jobs batch limitent aussi les actualisations fréquentes. Structured Streaming prolongera les analyses batch avec des micro-batches au jalon 2.

| Contrôle enregistré | Résultat |
| --- | --- |
| Spark / Scala / Python | 3.5.6 / 2.12 / 3.8.10 |
| Workers actifs / cœurs | 2 / 4 |
| Application / parallélisme | Jalon1-Partie1-Cluster / 4 |
| Test distribué | Somme de 0 à 999 = 499500 |
| Kafka / MinIO | Topic orders, 3 partitions / bucket lake |

defaultParallelism désigne le nombre de partitions par défaut. Les ressources matérielles sont contrôlées séparément. Sources enregistrées dans results/part1_cluster.json et results/spark_master.json.


---

# Partie 2 | Analyse RDD

## Source et adaptation des données

DoorDash ETA Prediction, version 1, contient 197 428 livraisons. Le manifeste documente l'exclusion de 10 lignes et la sélection de 200 restaurants et 24 500 commandes. Deux états observés par commande produisent 49 000 événements. L'adaptateur ajoute 1 000 doublons et retarde 2 450 événements originaux de 15 minutes au maximum, avec une graine de 2026.

Les montants sont conservés en USD dans amount_usd. city contient des marchés anonymisés Market-1 à Market-6. distance_km et les coordonnées restent nulles. Clients et livreurs sont simulés. Ces adaptations au schéma de l'énoncé sont documentées dans DATASET.md et doivent être présentées à l'enseignant.

## Chiffre d'affaires et panier moyen par marché

sc.textFile charge les JSONL, map applique json.loads et filter conserve DELIVERED. Le chiffre d'affaires additionne des centimes entiers. Le panier moyen agrège un couple (somme, nombre) avec reduceByKey. Les doublons restent inclus dans les parties 2 et 3.

| Marché | CA (USD) | Livraisons | Panier (USD) |
| --- | --- | --- | --- |
| Market-1 | 52 758,36 | 1667 | 31,65 |
| Market-2 | 314 594,75 | 12284 | 25,61 |
| Market-3 | 7 224,68 | 235 | 30,74 |
| Market-4 | 290 566,48 | 9780 | 29,71 |
| Market-5 | 9 246,22 | 389 | 23,77 |
| Market-6 | 14 561,81 | 649 | 22,44 |

Total de 25004 événements DELIVERED pour 688 952,30 USD.

| Top 5 des restaurants | Événements DELIVERED |
| --- | --- |
| DD-2-6865 | 387 |
| DD-2-314 | 381 |
| DD-2-1311 | 359 |
| DD-2-1686 | 331 |
| DD-2-6074 | 319 |

takeOrdered classe les restaurants par effectif décroissant, puis par identifiant croissant pour départager les ex aequo.


---

# RDD | Dépendances et exécution

## Transformations, actions et tolérance aux pannes

```text
textFile -> map(json.loads) -> filter(DELIVERED)
         -> map(city, (centimes, 1))
         -> reduceByKey(somme des couples) -> collect
```

map, filter et reduceByKey sont des transformations différées. collect, count et takeOrdered déclenchent les jobs. toDebugString expose le lineage dans results/part2_lineage.txt.

reduceByKey regroupe les valeurs d'une même clé entre partitions et provoque un shuffle. Une combinaison locale réduit le volume transféré. Les dépendances conservées dans le lineage permettent de recalculer une partition perdue depuis les sources encore accessibles.

## Stages relevés dans les traces Spark

| Application | Identifiant | Jobs | Stages terminés |
| --- | --- | --- | --- |
| part1 | app-20261114105747-0000 | 1 | 1 |
| part2 | app-20261114105804-0001 | 5 | 8 |
| part3 | app-20261114105828-0002 | 75 | 79 |

Le premier job RDD a deux stages. Le stage 0 lit les données et prépare le shuffle avec quatre tâches. Le stage 1 lit les partitions redistribuées et termine l'agrégation avec quatre tâches. Les cinq jobs de la partie 2 totalisent huit tentatives de stages terminées.

| Stage RDD | Dépendances | Tâches | Durée (ms) |
| --- | --- | --- | --- |
| 0 | Source | 4 | 6428 |
| 1 | 0 | 4 | 719 |
| 2 | Source | 4 | 711 |
| 3 | 2 | 4 | 251 |
| 4 | Source | 4 | 591 |
| 5 | 4 | 4 | 161 |
| 6 | Source | 4 | 343 |
| 7 | Source | 4 | 481 |

Ces tableaux sont issus de results/execution_metrics.json. Le schéma ci-dessus décrit les transformations du code. Les captures DAG et stages ont été réalisées le 28 novembre dans le History Server, sur les applications DoorDash du 14 novembre. Elles figurent dans les pages de preuves et dans evidence/.


---

# Partie 3 | DataFrames et SQL

## Schémas, jointure et stockage

orders_history.jsonl et restaurants.json sont lus avec StructType explicite et mode FAILFAST. Les identifiants sont StringType, amount_usd est DecimalType(12,2), items_count IntegerType, distance_km DoubleType et event_time TimestampType. Le référentiel contient identifiant, nom, marché, catégorie et coordonnées. Les schémas complets figurent dans src/common.py.

L'API DataFrame utilise groupBy et sum sur DELIVERED. Une vue temporaire permet de refaire le calcul en SQL. Les montants par marché sont identiques aux résultats RDD de la page 2, au centime près.

```text
SELECT city, SUM(amount_usd) AS revenue_usd
FROM orders WHERE status = 'DELIVERED' GROUP BY city
```

La jointure sur restaurant_id utilise 200 restaurants distincts. Les contrôles vérifient 50000 lignes en entrée, 50000 après jointure et 50000 relues en Parquet. Les champs obligatoires et les valeurs métier sont contrôlés avant écriture.

Le résultat nettoyé est écrit en Parquet Snappy sous s3a://lake/silver/orders_history/, partitionné par city. L'inventaire enregistré contient les six partitions Market-1 à Market-6 et un marqueur _SUCCESS.

## Lecture de explain(True)

```text
Parsed Logical Plan : Join UsingJoin(Inner, [restaurant_id])
Analyzed Logical Plan : resolution des colonnes et des types
Optimized Logical Plan : projections et filtres isnotnull
Physical Plan : BroadcastHashJoin [...], Inner, BuildRight
               +- BroadcastExchange
                  +- FileScan json [restaurants...]
```

Catalyst résout les types, simplifie les projections et applique les filtres sur les clés. Le plan physique diffuse le petit référentiel avec BroadcastHashJoin. broadcast est explicitement demandé dans le script et justifié par les 200 lignes du référentiel. La sortie intégrale est conservée dans results/part3_explain_join.txt.

## UDF et expression native

distance_band retourne court en dessous de 2 km, moyen de 2 à 5 km inclus et long au-delà de 5 km. Une distance nulle conserve null. Les cas null, 1,99, 2, 5 et 5,01 km sont testés pour les deux versions. Les 50 000 distances du jeu principal sont inconnues. Le benchmark reflète donc principalement le traitement des valeurs nulles.

when/otherwise évite les échanges Python/JVM et reste visible par Catalyst. L'agrégation sur la bande calculée force son évaluation pendant la mesure.


---

# SQL | CA par catégorie et marché

Après jointure au référentiel, le filtre DELIVERED et l'agrégation par city et category produisent les 79 groupes ci-dessous. Montants exprimés en USD et doublons conservés.

| Marché | Catégorie | CA USD | Marché | Catégorie | CA USD |
| --- | --- | --- | --- | --- | --- |
| M1 | american | 13 427,18 | M4 | NA | 2 174,66 |
| M1 | barbecue | 2 247,00 | M4 | alcohol | 2 640,33 |
| M1 | breakfast | 2 347,56 | M4 | american | 7 251,35 |
| M1 | burger | 2 708,12 | M4 | asian | 3 112,28 |
| M1 | chinese | 4 040,50 | M4 | bubble-tea | 2 499,25 |
| M1 | italian | 2 809,86 | M4 | burger | 19 227,91 |
| M1 | mediterranean | 4 974,78 | M4 | catering | 7 768,99 |
| M1 | pizza | 17 510,74 | M4 | chinese | 18 118,21 |
| M1 | sandwich | 503,20 | M4 | dessert | 23 539,12 |
| M1 | thai | 2 189,42 | M4 | dim-sum | 7 483,75 |
| M2 | alcohol | 2 701,06 | M4 | greek | 9 621,21 |
| M2 | american | 38 526,11 | M4 | hawaiian | 1 557,42 |
| M2 | asian | 3 684,62 | M4 | indian | 15 624,31 |
| M2 | barbecue | 11 190,24 | M4 | italian | 4 407,61 |
| M2 | breakfast | 5 042,25 | M4 | japanese | 10 809,51 |
| M2 | burger | 24 792,11 | M4 | korean | 3 626,33 |
| M2 | cafe | 1 211,86 | M4 | mediterranean | 16 945,75 |
| M2 | chinese | 6 438,59 | M4 | mexican | 16 682,12 |
| M2 | dessert | 28 666,91 | M4 | middle-eastern | 3 459,90 |
| M2 | greek | 17 339,85 | M4 | nepalese | 3 458,57 |
| M2 | hawaiian | 2 943,23 | M4 | other | 12 832,95 |
| M2 | indian | 8 044,14 | M4 | pasta | 4 906,74 |
| M2 | italian | 14 863,39 | M4 | pizza | 22 827,98 |
| M2 | japanese | 2 684,78 | M4 | salad | 17 179,53 |
| M2 | korean | 3 347,83 | M4 | sandwich | 2 637,15 |
| M2 | mediterranean | 1 751,94 | M4 | seafood | 8 919,89 |
| M2 | mexican | 45 080,53 | M4 | sushi | 7 907,05 |
| M2 | middle-eastern | 2 408,36 | M4 | thai | 17 878,81 |
| M2 | other | 4 093,00 | M4 | vietnamese | 15 467,80 |
| M2 | pasta | 3 099,70 | M5 | chinese | 4 020,23 |
| M2 | pizza | 27 505,56 | M5 | indian | 4 116,23 |
| M2 | salad | 1 503,97 | M5 | vietnamese | 1 109,76 |
| M2 | sandwich | 14 081,46 | M6 | american | 2 228,38 |
| M2 | seafood | 6 176,94 | M6 | dessert | 1 660,37 |
| M2 | steak | 7 084,72 | M6 | greek | 1 392,34 |
| M2 | sushi | 13 513,00 | M6 | mexican | 2 893,97 |
| M2 | thai | 10 923,95 | M6 | other | 1 185,64 |
| M2 | vietnamese | 5 894,65 | M6 | pizza | 3 061,78 |
| M3 | pizza | 4 092,86 | M6 | sandwich | 2 139,33 |
| M3 | salad | 3 131,82 |  |  |  |

M1 à M6 désignent Market-1 à Market-6. Source complète dans results/part3_sql.json, clé revenue_by_category.


---

# Mesures et reproductibilité

## Comparaison sur la même entrée JSON

| Calcul | Trois mesures (secondes) | Médiane (s) |
| --- | --- | --- |
| RDD | 0.922 / 0.972 / 0.646 | 0.922 |
| DataFrame | 1.059 / 0.575 / 0.399 | 0.575 |
| SQL | 0.759 / 0.472 / 1.322 | 0.759 |
| UDF | 0.893 / 0.868 / 0.605 | 0.868 |
| Native | 0.592 / 0.882 / 0.530 | 0.592 |

Protocole enregistré avec quatre cœurs d'Executors, une chauffe puis trois actions chronométrées, ordre décalé entre répétitions et aucun cache() explicite. Les caches système, JVM et S3 peuvent rester chauds. Le volume local et les distances nulles limitent la portée de la comparaison. Les premières actions incluent des coûts de démarrage distincts.

| API | Typage et optimisation |
| --- | --- |
| RDD | Objets Python dynamiques, transformations explicites et absence d'optimisation relationnelle Catalyst. |
| DataFrame / SQL | Colonnes avec schéma, optimisation Catalyst, exécution JVM et optimisations Tungsten avec génération de code. |
| Dataset[T] | API typée Scala/Java avec encodeurs et moteur SQL. Comparaison théorique, cette API typée est absente de PySpark. |

## Lancement et validation

```text
# Depuis la racine du depot, Docker Desktop demarre
.\jalon-1\run.ps1 -Build
```

Le script prépare les données, démarre les services et exécute les parties 1 à 3, la validation et la collecte des preuves. Un accès réseau est nécessaire lors de la première préparation du dataset et de la construction des images. Les versions sont enregistrées dans results/versions.json.

La validation indépendante Python porte sur les montants, paniers moyens, top 5, catégories, intégrité du référentiel et classes de distance. Les assertions Spark vérifient aussi la relecture Parquet. Le statut enregistré est PASS. Ce rapport reprend cette exécution sauvegardée du 14 novembre.

## Vérification des preuves d'interface

Le cluster a été redémarré le 28 novembre 2026. Le Master affiche deux Workers actifs et quatre cœurs. Le History Server restitue les jobs, DAG et stages des applications DoorDash du 14 novembre. MinIO montre le bucket lake, les six partitions city=Market-1 à city=Market-6 et les fichiers Parquet écrits le 14 novembre. Les huit captures du dossier evidence/ ont été actualisées.

Les mesures restent celles de l'exécution enregistrée du 14 novembre. Les captures du 28 novembre consultent cette exécution et les objets conservés dans MinIO. La date d'une capture et la date d'exécution sont ainsi documentées séparément.

Références du dépôt dans DATASET.md et results/. Source déclarée par le manifeste, DoorDash ETA Prediction v1 sur Kaggle, dharun4772/doordash-eta-prediction. Documentation Apache Spark 3.5.6, Cluster Mode Overview, RDD Programming Guide et Spark SQL Guide. Cahier des charges du projet, sections 3.1 à 3.3.


---

# Preuves | Cluster et bucket

Captures réalisées le 28 novembre 2026. Les originaux sont conservés dans evidence/.

Figure 1 - Spark Master, deux Workers ALIVE et quatre cœurs disponibles après redémarrage du cluster.

![Figure 1 - Spark Master, deux Workers ALIVE et quatre cœurs disponibles après redémarrage du cluster.](../evidence/01-spark-master.png)

Figure 2 - Console MinIO, bucket lake accessible. Ce stockage partagé contient également les sorties du jalon 2.

![Figure 2 - Console MinIO, bucket lake accessible. Ce stockage partagé contient également les sorties du jalon 2.](../evidence/02-minio-lake.jpg)


---

# Preuves | DAG et stages Spark

History Server, exécution DoorDash du 14 novembre. Application RDD app-20261114105804-0001 et application SQL app-20261114105828-0002.

Figure 3 - Job 0 RDD réussi, deux stages avec quatre tâches chacun. Le shuffle écrit puis relit 1 424 octets.

![Figure 3 - Job 0 RDD réussi, deux stages avec quatre tâches chacun. Le shuffle écrit puis relit 1 424 octets.](../evidence/04-rdd-dag.png)

Figure 4 - Job 0 DataFrame réussi, Scan JSON, WholeStageCodegen et Exchange. Un stage de quatre tâches est visible. Le plan SQL complet englobe plusieurs jobs et les étapes AQE.

![Figure 4 - Job 0 DataFrame réussi, Scan JSON, WholeStageCodegen et Exchange. Un stage de quatre tâches est visible. Le plan SQL complet englobe plusieurs jobs et les étapes AQE.](../evidence/05-dataframe-dag.png)


---

# Preuves | Parquet dans MinIO

Sortie batch s3a://lake/silver/orders_history/. Captures du 28 novembre, objets écrits le 14 novembre.

Figure 5 - Les six partitions city=Market-1 à city=Market-6 et le marqueur _SUCCESS sont visibles.

![Figure 5 - Les six partitions city=Market-1 à city=Market-6 et le marqueur _SUCCESS sont visibles.](../evidence/06-minio-partitions.jpg)

Figure 6 - Quatre fichiers Snappy Parquet dans city=Market-1. Les noms et les tailles correspondent à l'inventaire enregistré.

![Figure 6 - Quatre fichiers Snappy Parquet dans city=Market-1. Les noms et les tailles correspondent à l'inventaire enregistré.](../evidence/08-minio-parquet.jpg)
