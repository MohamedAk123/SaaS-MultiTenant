# Plateforme Big Data pour un SaaS multi-tenant

Analyse des activités en temps réel avec Apache Spark, Kafka, GraphX et GraphFrames

- **Module** : Écosystème Big Data 2 - EMSI - 2026/2027
- **Binôme** : Mohamed Ait kajate et Yasser El Yemni
- **Jalons** : Jalon 1 (Parties 1 à 3, batch) et Jalon 2 (Parties 4 à 6, streaming et graphes)
- **Exécution de référence** : 14 novembre 2026 (UTC), captures actualisées le 28 novembre 2026
- **Dépôt** : github.com/MohamedAk123/SaaS-MultiTenant
- **Annexe** : report/annexe-preuves.pdf : captures et preuves obligatoires

## 1. Introduction

Le projet construit une chaîne analytique qui complète une application SaaS multi-tenant sans surcharger sa base transactionnelle. Les événements métier sont publiés dans Kafka, traités par Spark en batch puis en streaming, conservés dans un lac MinIO organisé en couches Bronze, Silver et Gold, puis restitués dans un tableau de bord Next.js. Une analyse de graphes utilisateurs-rôles-ressources, menée avec GraphFrames et GraphX, contrôle l’isolation entre tenants.

Le rapport suit les six parties du cahier des charges. Chaque section présente la mise en place, les résultats mesurés et les réponses aux questions théoriques. Les captures et sorties complètes sont regroupées dans l’annexe des preuves.

## 2. Architecture et données

### 2.1 Chaîne de traitement

```text
SaaS Next.js/PostgreSQL -> Kafka -> Spark Structured Streaming -> MinIO Bronze/Silver/Gold -> Next.js
                                   Spark -> GraphFrames / GraphX -> gold/graph_analysis
```

L’environnement est décrit par Docker Compose : Kafka en mode KRaft, un Spark Master et deux Workers, MinIO, un History Server et JupyterLab. Le code est en PySpark, sauf l’analyse GraphX écrite en Scala.

### 2.2 Jeu de données

Le flux orders rejoue le dataset public <b>DoorDash ETA Prediction (Kaggle, v1)</b> : 197 428 livraisons de 2015. La sélection retient 200 restaurants et 24 500 commandes, soit 49 000 événements CREATED et DELIVERED. Elle ajoute 1 000 doublons et 5 % de retards de 1 à 900 s (graine 2026), conformément au générateur demandé. Les montants restent en USD, city désigne un marché anonymisé (Market-1 à Market-6, un tenant par marché). Distances et coordonnées absentes restent nulles. Livreurs, clients, utilisateurs et rôles sont simulés et étiquetés comme tels (DATASET.md).

## 3. Partie 1 - Mise en place du cluster et positionnement

### 3.1 Déploiement

La SparkSession se connecte à <b>spark://spark-master:7077</b> : Spark 3.5.6, appName Jalon1-Partie1-Cluster, defaultParallelism=4. Le Master annonce <b>2 Workers actifs et 4 cœurs</b>. Le bucket lake et le topic orders à trois partitions sont créés par bootstrap.py.

![Figure 2 - Interface Spark Master (port 8080) : deux Workers ALIVE, 4 cœurs, 3 Go.](../jalon-1/evidence/01-spark-master.png)

### 3.2 Rôles des composants

| Composant | Rôle dans ce déploiement |
| --- | --- |
| Driver (Jupyter) | Exécute le programme, construit le DAG, découpe en stages et en tâches, collecte les résultats. |
| SparkContext | Point d’entrée : connexion au Cluster Manager, création des RDD, planification des jobs. |
| Cluster Manager | Master standalone : alloue les cœurs et la mémoire des deux Workers aux applications. |
| Executors | Processus JVM lancés sur les Workers : exécutent les tâches, conservent shuffles, caches et états. |

### 3.3 Limites de MapReduce corrigées par Spark

<b>Matérialisation sur disque.</b> Une chaîne MapReduce écrit chaque résultat intermédiaire dans HDFS ; Spark enchaîne les transformations dans un DAG et garde les données en mémoire, ce qui sert les calculs répétés des parties 2 et 3. <b>Batch seul et latence de lancement.</b> MapReduce ne propose ni streaming ni requêtes interactives ; Spark unifie batch, SQL, streaming par micro-batches (parties 4 et 5) et graphes (partie 6) dans un même moteur.

## 4. Partie 2 - Traitement batch avec SparkCore (RDD)

### 4.1 Chiffre d’affaires et panier moyen par ville

Le fichier orders_history.jsonl (50 000 lignes) est lu avec sc.textFile, parsé par json.loads et filtré sur DELIVERED. Le CA et le panier moyen sont calculés en un passage avec reduceByKey sur des couples (somme en centimes, nombre). Les doublons sont conservés à ce stade : le dédoublonnage relève de la partie 5.

| Marché | CA (USD) | Livraisons | Panier moyen (USD) |
| --- | --- | --- | --- |
| Market-1 | 52,758.36 | 1667 | 31.65 |
| Market-2 | 314,594.75 | 12284 | 25.61 |
| Market-3 | 7,224.68 | 235 | 30.74 |
| Market-4 | 290,566.48 | 9780 | 29.71 |
| Market-5 | 9,246.22 | 389 | 23.77 |
| Market-6 | 14,561.81 | 649 | 22.44 |

*Tableau 1 - CA par ville - total 25,004 livraisons, 688,952.30 USD.*

| Top 5 restaurants | Commandes livrées |
| --- | --- |
| DD-2-6865 | 387 |
| DD-2-314 | 381 |
| DD-2-1311 | 359 |
| DD-2-1686 | 331 |
| DD-2-6074 | 319 |

*Tableau 2 - Top 5 obtenu par takeOrdered(5).*

### 4.2 Lineage, DAG et tolérance aux pannes

```text
textFile -> map(json.loads) -> filter(DELIVERED) -> map(city, (centimes, 1)) -> reduceByKey -> collect
```

textFile, map, filter et reduceByKey sont des <b>transformations</b> paresseuses ; collect, count et takeOrdered sont des <b>actions</b> qui déclenchent les jobs. reduceByKey combine d’abord localement puis redistribue les clés : ce <b>shuffle</b> sépare le job en deux stages (Shuffle Write 1 424 o puis Shuffle Read). L’application complète compte <b>5 jobs et 8 stages</b>. Le lineage (toDebugString) garde la suite des dépendances : une partition perdue est recalculée depuis la source.

![Figure 3 - DAG du job 0 dans Spark UI : stage 0 (textFile, map) et stage 1 après le shuffle.](../jalon-1/evidence/04-rdd-dag.png)

## 5. Partie 3 - Spark SQL et DataFrames

### 5.1 Schéma explicite, SQL et jointure

Les deux fichiers sont lus avec un StructType explicite (TimestampType, DecimalType(12,2), IntegerType, DoubleType) en mode FAILFAST, sans inférence. Le CA par ville est recalculé avec l’API DataFrame puis en SQL après createOrReplaceTempView : les trois API donnent des montants identiques au centime. La jointure avec les 200 restaurants fournit le CA par catégorie et par ville. <b>50,000 lignes en entrée, 50,000 après jointure, 50,000 relues</b> dans lake/silver/orders_history/, partitionné par city (Parquet Snappy).

### 5.2 UDF distance_band et version native

L’UDF Python et l’expression when/otherwise renvoient court (&lt; 2 km), moyen (2 à 5 km) ou long (&gt; 5 km), vérifiées sur 1,99 / 2 / 5 / 5,01 km. La version native reste visible par Catalyst, est compilée par la génération de code Tungsten et évite la sérialisation des lignes entre la JVM et le processus Python : elle est donc plus performante.

### 5.3 Plan d’exécution (explain)

```text
== Optimized Logical Plan ==  Join Inner, rightHint=(strategy=broadcast) ; Filter isnotnull(restaurant_id)
== Physical Plan ==  BroadcastHashJoin [restaurant_id], Inner, BuildRight
                       +- BroadcastExchange <- FileScan json [restaurants]
```

Les plans Parsed et Analyzed résolvent colonnes et types ; Catalyst ajoute les filtres isnotnull et propage le hint ; le plan physique choisit un <b>BroadcastHashJoin</b>, le référentiel de 200 lignes étant diffusé à chaque Executor.

### 5.4 RDD, DataFrame et Dataset

| API / calcul | Trois mesures (s) | Médiane (s) |
| --- | --- | --- |
| RDD | 0.922 / 0.972 / 0.646 | 0.922 |
| DataFrame | 1.059 / 0.575 / 0.399 | 0.575 |
| SQL | 0.759 / 0.472 / 1.322 | 0.759 |
| UDF | 0.893 / 0.868 / 0.605 | 0.868 |
| Native | 0.592 / 0.882 / 0.530 | 0.592 |

*Tableau 3 - Temps mesurés : même entrée, 4 cœurs, une chauffe, trois répétitions en ordre alterné.*

Le <b>RDD</b> manipule des objets Python opaques, sans optimiseur. Le <b>DataFrame</b> et le SQL portent un schéma : Catalyst réécrit le plan et Tungsten exécute en JVM avec génération de code, d’où une médiane plus basse. Le <b>Dataset[T]</b> ajoute le typage statique (Scala/Java) avec les mêmes optimisations ; il n’existe pas en PySpark. Sur ce petit volume, les écarts restent de l’ordre de la variance et ne constituent pas un classement universel.

## 6. Partie 4 - Structured Streaming depuis Kafka

### 6.1 Modèle source - transformation - sink

producer.py --mode kafka --rate 20 publie dans orders. spark.readStream.format("kafka") lit le topic ; from_json convertit value avec le schéma de la partie 3. Le flux est une <b>table infinie</b> : chaque micro-batch y ajoute des lignes et la requête met à jour son résultat. Quatre requêtes indépendantes, chacune avec son checkpoint, alimentent la console append, la console complete (comptage ville x statut), Bronze (JSON brut et métadonnées Kafka) et Silver.

| Mode de sortie | Ce qui est émis à chaque trigger |
| --- | --- |
| append | Uniquement les nouvelles lignes ; pour un agrégat, seulement les fenêtres finalisées par le watermark. |
| update | Les lignes du résultat modifiées depuis le trigger précédent. |
| complete | Toute la table de résultat ; réservé aux agrégations (comptage ville x statut en console). |

<b>Micro-batch</b> (trigger(processingTime="5 seconds")) : Spark traite des lots successifs, accepte toutes les opérations avec état et permet l’exactly-once. <b>Traitement continu</b> (trigger(continuous="1 second")) : latence de l’ordre de la milliseconde, mais garantie at-least-once et opérations limitées (pas d’agrégation). Le pipeline utilise donc le micro-batch.

### 6.2 Micro-batches observés

| Requête | Lots non vides | Trigger maximal (ms) |
| --- | --- | --- |
| bronze | 21 | 11724 |
| silver | 19 | 17882 |
| raw_console | 4 | 8999 |
| counts_console | 5 | 15170 |

*Tableau 4 - Progression des requêtes (StreamingQueryProgress).*

### 6.3 Watermark et événement en retard

Le watermark vaut le maximum d’event_time déjà vu moins 10 minutes. Dans nos journaux, une sonde datée de 15 minutes avant ce maximum est arrivée après sa progression : elle est <b>présente en Bronze (1 ligne) et absente de Silver (0 ligne)</b>. L’événement, plus ancien que le watermark, est écarté de l’état et des agrégats. Un retard sous le seuil serait accepté.

## 7. Partie 5 - Pipeline de production Spark-Kafka

### 7.1 Nettoyage, dédoublonnage et enrichissement

Silver filtre les lignes invalides, applique withWatermark("event_time", "10 minutes").dropDuplicates(["order_id", "status"]), joint le référentiel restaurants (jointure stream-static diffusée), ajoute distance_band et écrit en Parquet dans lake/silver/orders_clean/, partitionné par city et date. Les 20 doublons injectés sont écartés.

### 7.2 Fenêtres et couche Gold Delta Lake

| Fenêtre | Calcul |
| --- | --- |
| Tumbling 10 min | Par ville : commandes créées et livrées, CA des livraisons -> lake/gold/kpi_city_10min/ (Delta). |
| Sliding 10 min / 5 min | Par ville : taux d’annulation = CANCELLED / (DELIVERED + CANCELLED). |
| Session, inactivité 5 min | Par courier_id : durée de session = dernière - première activité. |

Résultats : <b>36 fenêtres tumbling</b>, 49 fenêtres sliding et 152 sessions. Les fenêtres Gold correspondent exactement à une agrégation batch indépendante de Silver. Le taux d’annulation est nul car la source ne contient que des livraisons ; un test dédié vérifie le calcul avec des CANCELLED.

| Version | Opération | Mode / époque | Lignes ajoutées |
| --- | --- | --- | --- |
| 1 | STREAMING UPDATE | Append / 1 | 37 |
| 0 | STREAMING UPDATE | Append / 0 | 0 |

*Tableau 5 - DESCRIBE HISTORY de la table Gold relue en batch : une transaction Delta par micro-batch.*

### 7.3 Reprise après arrêt : offsets et consumer groups

| Étape | Résultat observé |
| --- | --- |
| Avant arrêt | 600 clés distinctes en Silver. |
| Producteur seul | 2400 événements en 120 s (20/s), requêtes arrêtées. |
| Après redémarrage | 3000 lignes = 600 + 2 400, rattrapage en 30.9 s. |
| Validation | Bronze 3623, Silver 3602 : ni perte ni doublon sur les clés (order_id, status). |

*Tableau 6 - Expérience d’arrêt et de reprise réellement exécutée.*

```text
avant : offsets/5  {"orders":{"2":256,"1":188,"0":176}}
après : offsets/11  {"orders":{"2":1120,"1":908,"0":992}}
```

Au redémarrage, la requête relit son dernier fichier checkpoints/.../offsets et reprend exactement à ces positions, indépendamment de startingOffsets. Spark gère lui-même ses offsets et ne les valide pas dans Kafka : kafka-consumer-groups.sh --describe ne montre donc aucun offset validé pour son groupe (preuve en annexe B4).

### 7.4 Garantie exactly-once

Elle repose sur trois éléments : une <b>source rejouable</b> (Kafka conserve les messages et Spark relit une plage d’offsets), un <b>checkpoint</b> qui enregistre offsets et état avant chaque lot, et un <b>sink idempotent ou transactionnel</b> (journal _spark_metadata du sink fichier, transaction Delta par époque). Un lot rejoué après une panne n’est donc jamais validé deux fois. Le sink console n’a ni journal ni transaction : il peut réafficher un lot après reprise.

## 8. Partie 6 - Analyse de graphes avec GraphX et GraphFrames

### 8.1 Modèle du graphe multi-tenant

Les 200 restaurants deviennent des ressources ; utilisateurs, rôles et droits sont générés pour l’exercice. Chaque identifiant inclut le tenant et le type (tenant-1:role:manager), puis reçoit un VertexId Long unique : aucune collision entre entreprises clientes.

| Objet | Schéma |
| --- | --- |
| Sommet | id, vertex_id (Long), tenant_id, type (user | role | resource), label, provenance |
| Arête | src, dst, tenant_id, relationship (HAS_ROLE | CAN_ACCESS | ACCESSED), provenance |

| Tenant | Sommets | Arêtes | Ressources |
| --- | --- | --- | --- |
| tenant-1 | 33 | 63 | 18 |
| tenant-2 | 106 | 258 | 91 |
| tenant-3 | 17 | 21 | 2 |
| tenant-4 | 91 | 218 | 76 |
| tenant-5 | 20 | 29 | 5 |
| tenant-6 | 23 | 37 | 8 |

*Tableau 7 - Graphe par tenant : 290 sommets et 626 arêtes au total.*

![Figure 4 - Sous-graphe du tenant-1 : chaînes utilisateur -> rôle -> ressource.](../jalon-2/evidence/graph-subgraph.svg)

### 8.2 GraphFrames (PySpark) : motifs et degrés

```text
g.find("(u)-[ur]->(r); (r)-[rr]->(s)").filter(HAS_ROLE, CAN_ACCESS, même tenant)
```

Le motif retourne <b>1641 chaînes utilisateur -> rôle -> ressource</b>. degrees, inDegrees et outDegrees repèrent les rôles très connectés (manager du tenant-2 : degré 96) et l’opérateur cumulant trois rôles. Degrés en 5.87 s, motifs en 2.64 s.

### 8.3 GraphX (Scala) : degrés, composantes et PageRank

GraphAnalysis.scala relit les exports Parquet, construit pour chaque tenant un Graph(verticesRDD, edgesRDD) et calcule degrees, connectedComponents et pageRank(tol = 1e-6).

| Tenant | Degrés (s) | Composantes (s) | PageRank (s) |
| --- | --- | --- | --- |
| tenant-1 | 0.426 | 2.213 | 1.913 |
| tenant-2 | 0.141 | 1.142 | 1.367 |
| tenant-3 | 0.157 | 0.998 | 1.393 |
| tenant-4 | 0.165 | 0.837 | 1.283 |
| tenant-5 | 0.124 | 1.119 | 1.172 |
| tenant-6 | 0.113 | 0.887 | 0.897 |

*Tableau 8 - Temps GraphX par graphe de tenant.*

| Sommet (extrait) | Tenant | Degré | PageRank |
| --- | --- | --- | --- |
| t-3:resource:DD-3-3164 | tenant-3 | 4 | 3.65806 |
| t-3:resource:DD-3-5470 | tenant-3 | 3 | 2.31809 |
| t-5:resource:DD-5-5221 | tenant-5 | 4 | 2.21582 |
| t-5:role:manager | tenant-5 | 10 | 2.10457 |
| t-6:role:manager | tenant-6 | 13 | 2.07471 |

*Tableau 9 - Sommets les plus centraux selon PageRank.*

### 8.4 Comparaison des deux analyses

Sur le même graphe, <b>290 sommets comparés et zéro différence de degré</b>. GraphX trouve 6 composantes connexes, une par tenant, confirmées par un parcours Python indépendant. GraphFrames offre une API déclarative sur DataFrames, optimisée par Catalyst et utilisable en PySpark ; GraphX offre des algorithmes itératifs sur RDD en Scala. Les temps n’ont pas le même périmètre (une mesure globale contre six graphes) et ne désignent pas une API plus rapide. La centralité décrit une structure ; elle ne prouve pas un accès frauduleux.

### 8.5 Anomalies et isolation des tenants

| Règle d’alerte | Seuil | Cas |
| --- | --- | --- |
| Utilisateur cumulant des rôles | HAS_ROLE >= 3 | 6 |
| Ressource très accessible | CAN_ACCESS entrants >= 3 | 6 |
| Lien entre tenants | toute arête inter-tenant | 0 |

*Tableau 10 - Règles explicites et cas signalés pour revue.*

L’isolation est vérifiée séparément des alertes : le validateur rejette trois cas construits (arête inter-tenant, collision d’identifiant, arête orpheline) et le graphe analysé ne contient aucun lien entre tenants. Les indicateurs et motifs sont écrits dans lake/gold/graph_analysis/ (vertices, edges, motifs, anomalies, graphframes_degrees, graphx), partitionnés par tenant_id ; le tableau de bord affiche les alertes et PageRank du tenant connecté.

## 9. Application SaaS et tableau de bord

```text
Next.js -> transaction PostgreSQL (activity + outbox) -> Kafka saas-events (3 partitions)
        -> Spark Structured Streaming -> Delta sur MinIO -> vue par tenant -> API Next.js -> navigateur
```

Une session PostgreSQL (cookie HTTP-only) associe l’utilisateur à son tenant ; les routes filtrent côté serveur les fenêtres de commandes, les compteurs d’actions, d’erreurs et d’accès, et les résultats de graphes. Le service outbox publie les messages confirmés ; Spark les dédoublonne avec un watermark de 10 minutes.

| Essai | Événements | Médiane (s) | Maximum (s) |
| --- | --- | --- | --- |
| Premier traitement | 3 | 47.39 | 47.43 |
| Après démarrage | 3 | 9.79 | 9.82 |

*Tableau 11 - Latence de bout en bout : création PostgreSQL -> première réponse API contenant l’événement.*

## 10. Reproductibilité

| Dépendance | Version |
| --- | --- |
| Spark / Scala / Python / Java | 3.5.6 / 2.12 / 3.8.10 / OpenJDK 11 |
| Kafka (KRaft) / connecteur Spark | 3.9.1 / spark-sql-kafka-0-10_2.12:3.5.6 |
| Delta Lake | delta-spark_2.12:3.3.2 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 |
| MinIO / S3A | RELEASE.2025-04-22T22-12-26Z / hadoop-aws 3.3.4 |
| Tableau de bord | Next.js 16.4.6, PostgreSQL 16, KafkaJS 2.2.4 |

*Tableau 12 - Versions compatibles utilisées.*

<b>GraphFrames</b> : le JAR graphframes-0.8.4-spark3.5-s_2.12 est copié dans /opt/spark/jars et ajouté au PYTHONPATH par docker/spark/Dockerfile (équivalent : --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12). <b>GraphX</b> : tools/run_graphx.sh compile GraphAnalysis.scala avec le scalac 2.12 de Spark, l’empaquette en JAR et lance spark-submit --class GraphAnalysis. Le reste se lance par les scripts PowerShell suivants.

```text
.\run-jalon2.ps1 -Build        # cluster, données, streaming, GraphFrames, GraphX, validations
.\jalon-1\run.ps1 -Build       # parties 1 à 3
.\run-dashboard.ps1            # tableau de bord sur http://localhost:3000
```

## 11. Limites et conclusion

<b>Limites.</b> Le flux rejoue un historique de 2015 bruité ; les marchés ne sont pas des villes identifiées, les montants sont en USD et les distances inconnues. Sessions et droits reposent sur des identifiants simulés. La reprise testée est un arrêt propre, non une panne en plein commit. Une machine, un broker et un Master ne démontrent pas une haute disponibilité. Les durées de trigger mesurent le calcul d’un lot, pas la latence de chaque message.

<b>Conclusion.</b> La preuve de concept couvre toute la chaîne demandée : collecte Kafka, traitement distribué en batch et en streaming, lac Bronze-Silver-Gold avec Delta Lake, reprise sans perte ni doublon, analyse de graphes comparée entre GraphFrames et GraphX avec contrôle d’isolation, et restitution par tenant dans Next.js. Chaque résultat est reproductible à partir du dépôt et vérifié par des contrôles automatiques.
