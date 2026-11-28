"""Rebuild the milestone report from its saved DoorDash execution results."""
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import (
    Image, PageBreak, Paragraph, Preformatted, SimpleDocTemplate, Spacer, Table, TableStyle,
)

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "report"


def load(name):
    return json.loads((ROOT / name).read_text(encoding="utf-8-sig"))


p1 = load("results/part1_cluster.json")
p2 = load("results/part2_rdd.json")
p3 = load("results/part3_sql.json")
metrics = load("results/execution_metrics.json")
manifest = load("data/generation_manifest.json")
inventory = load("results/minio_inventory.json")
validation = load("results/validation.json")
versions = load("results/versions.json")
assert {r["city"]: r["revenue_cents"] for r in p2["cities"]} == p3["revenue_cents_dataframe"] == p3["revenue_cents_sql"]
assert validation["status"] == "PASS"

styles = getSampleStyleSheet()
navy = colors.HexColor("#17324d")
teal = colors.HexColor("#00838f")
styles.add(ParagraphStyle(name="ReportTitle", fontName="Helvetica-Bold", fontSize=20, leading=24, textColor=navy, spaceAfter=13))
styles.add(ParagraphStyle(name="ReportHead", fontName="Helvetica-Bold", fontSize=11, leading=14, textColor=teal, spaceBefore=10, spaceAfter=7))
styles.add(ParagraphStyle(name="ReportBody", fontName="Helvetica", fontSize=9, leading=12.5, spaceAfter=8))
styles.add(ParagraphStyle(name="ReportSmall", fontName="Helvetica", fontSize=7.4, leading=9.6, spaceAfter=6))
styles.add(ParagraphStyle(name="ReportCode", fontName="Courier", fontSize=7.1, leading=10, spaceAfter=9))
story = []
markdown = []


def title(text):
    story.append(Paragraph(escape(text), styles["ReportTitle"]))
    markdown.append("# " + text + "\n")


def heading(text):
    story.append(Paragraph(escape(text), styles["ReportHead"]))
    markdown.append("## " + text + "\n")


def paragraph(text, small=False):
    story.append(Paragraph(escape(text), styles["ReportSmall" if small else "ReportBody"]))
    markdown.append(text + "\n")


def table(headers, rows, widths=None, compact=False):
    data = [[Paragraph(escape(str(cell)), styles["ReportSmall"]) for cell in row] for row in [headers] + rows]
    result = Table(data, colWidths=widths or [499 / len(headers)] * len(headers), repeatRows=1, hAlign="LEFT")
    result.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#dceef0")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f3f6fa")]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 5),
        ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ("TOPPADDING", (0, 0), (-1, -1), 1 if compact else 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 1 if compact else 3),
        ("LINEBELOW", (0, 0), (-1, 0), 0.6, teal),
    ]))
    story.extend([result, Spacer(1, 8)])
    markdown.append("| " + " | ".join(headers) + " |\n| " + " | ".join(["---"] * len(headers)) + " |\n" + "\n".join("| " + " | ".join(map(str, row)) + " |" for row in rows) + "\n")


def code(text):
    story.append(Preformatted(text, styles["ReportCode"]))
    markdown.append("```text\n" + text + "\n```\n")


def page():
    story.append(PageBreak())
    markdown.append("\n---\n")


def money(value):
    return f"{float(value):,.2f}".replace(",", " ").replace(".", ",")


title("Jalon 1 | Cluster et analyses batch")
paragraph("Écosystème Big Data 2 - EMSI - Année universitaire 2026/2027")
paragraph("Binôme\nMohamed Ait kajate et Yasser El Yemni")
paragraph("Parties 1, 2 et 3 - Échéance du 29 novembre 2026. Rapport actualisé le 28 novembre 2026 à partir des résultats enregistrés le 14 novembre 2026 (UTC).")
heading("Partie 1 - Déploiement et positionnement")
paragraph("Docker Compose déploie Kafka en mode KRaft, Spark Master et deux Workers, MinIO et Jupyter. Le History Server permet de consulter les applications terminées. La SparkSession se connecte à spark://spark-master:7077.")
table(["Composant", "Rôle dans ce déploiement"], [
    ["Driver", "Programme lancé dans Jupyter, construit les plans et coordonne les tâches."],
    ["SparkContext", "Connexion au cluster, point d'entrée des RDD et planification des jobs."],
    ["Cluster Manager", "Le Master standalone alloue les ressources. Les Workers lancent les Executors."],
    ["Executors", "Exécutent les tâches sur les partitions, les échanges et le stockage des données persistées."],
], [115, 384])
paragraph("Les chaînes MapReduce matérialisent souvent leurs intermédiaires sur disque. Spark permet leur réutilisation en mémoire pour les analyses successives. Les coûts de lancement des jobs batch limitent aussi les actualisations fréquentes. Structured Streaming prolongera les analyses batch avec des micro-batches au jalon 2.")
table(["Contrôle enregistré", "Résultat"], [
    ["Spark / Scala / Python", f"{versions['spark']} / {versions['scala']} / {versions['python']}"],
    ["Workers actifs / cœurs", f"{p1['alive_workers']} / {p1['worker_cores']}"],
    ["Application / parallélisme", f"{p1['app_name']} / {p1['default_parallelism']}"],
    ["Test distribué", f"Somme de 0 à 999 = {p1['test_sum']}"],
    ["Kafka / MinIO", "Topic orders, 3 partitions / bucket lake"],
], [180, 319])
paragraph("defaultParallelism désigne le nombre de partitions par défaut. Les ressources matérielles sont contrôlées séparément. Sources enregistrées dans results/part1_cluster.json et results/spark_master.json.", True)

page()
title("Partie 2 | Analyse RDD")
heading("Source et adaptation des données")
paragraph("DoorDash ETA Prediction, version 1, contient 197 428 livraisons. Le manifeste documente l'exclusion de 10 lignes et la sélection de 200 restaurants et 24 500 commandes. Deux états observés par commande produisent 49 000 événements. L'adaptateur ajoute 1 000 doublons et retarde 2 450 événements originaux de 15 minutes au maximum, avec une graine de 2026.")
paragraph("Les montants sont conservés en USD dans amount_usd. city contient des marchés anonymisés Market-1 à Market-6. distance_km et les coordonnées restent nulles. Clients et livreurs sont simulés. Ces adaptations au schéma de l'énoncé sont documentées dans DATASET.md et doivent être présentées à l'enseignant.")
heading("Chiffre d'affaires et panier moyen par marché")
paragraph("sc.textFile charge les JSONL, map applique json.loads et filter conserve DELIVERED. Le chiffre d'affaires additionne des centimes entiers. Le panier moyen agrège un couple (somme, nombre) avec reduceByKey. Les doublons restent inclus dans les parties 2 et 3.")
table(["Marché", "CA (USD)", "Livraisons", "Panier (USD)"], [[r['city'], money(r['revenue_usd']), r['delivered_events'], money(r['average_usd'])] for r in p2['cities']], [110, 140, 110, 139])
paragraph(f"Total de {p2['delivered_events']} événements DELIVERED pour {money(sum(r['revenue_cents'] for r in p2['cities']) / 100)} USD.")
table(["Top 5 des restaurants", "Événements DELIVERED"], [[r['restaurant_id'], r['delivered_events']] for r in p2['top5_restaurants']], [249, 250])
paragraph("takeOrdered classe les restaurants par effectif décroissant, puis par identifiant croissant pour départager les ex aequo.", True)

page()
title("RDD | Dépendances et exécution")
heading("Transformations, actions et tolérance aux pannes")
code("textFile -> map(json.loads) -> filter(DELIVERED)\n         -> map(city, (centimes, 1))\n         -> reduceByKey(somme des couples) -> collect")
paragraph("map, filter et reduceByKey sont des transformations différées. collect, count et takeOrdered déclenchent les jobs. toDebugString expose le lineage dans results/part2_lineage.txt.")
paragraph("reduceByKey regroupe les valeurs d'une même clé entre partitions et provoque un shuffle. Une combinaison locale réduit le volume transféré. Les dépendances conservées dans le lineage permettent de recalculer une partition perdue depuis les sources encore accessibles.")
heading("Stages relevés dans les traces Spark")
table(["Application", "Identifiant", "Jobs", "Stages terminés"], [[key, metrics[key]['application_id'], metrics[key]['number_of_jobs'], metrics[key]['number_of_completed_stage_attempts']] for key in ('part1', 'part2', 'part3')], [65, 244, 55, 135])
paragraph("Le premier job RDD a deux stages. Le stage 0 lit les données et prépare le shuffle avec quatre tâches. Le stage 1 lit les partitions redistribuées et termine l'agrégation avec quatre tâches. Les cinq jobs de la partie 2 totalisent huit tentatives de stages terminées.")
table(["Stage RDD", "Dépendances", "Tâches", "Durée (ms)"], [[r['stage_id'], ', '.join(map(str, r['parents'])) or 'Source', r['tasks'], r['duration_ms']] for r in metrics['part2']['completed_stages']], [100, 160, 90, 149])
paragraph("Ces tableaux sont issus de results/execution_metrics.json. Le schéma ci-dessus décrit les transformations du code. Les captures DAG et stages ont été réalisées le 28 novembre dans le History Server, sur les applications DoorDash du 14 novembre. Elles figurent dans les pages de preuves et dans evidence/.", True)

page()
title("Partie 3 | DataFrames et SQL")
heading("Schémas, jointure et stockage")
paragraph("orders_history.jsonl et restaurants.json sont lus avec StructType explicite et mode FAILFAST. Les identifiants sont StringType, amount_usd est DecimalType(12,2), items_count IntegerType, distance_km DoubleType et event_time TimestampType. Le référentiel contient identifiant, nom, marché, catégorie et coordonnées. Les schémas complets figurent dans src/common.py.")
paragraph("L'API DataFrame utilise groupBy et sum sur DELIVERED. Une vue temporaire permet de refaire le calcul en SQL. Les montants par marché sont identiques aux résultats RDD de la page 2, au centime près.")
code("SELECT city, SUM(amount_usd) AS revenue_usd\nFROM orders WHERE status = 'DELIVERED' GROUP BY city")
paragraph(f"La jointure sur restaurant_id utilise {p3['restaurant_rows']} restaurants distincts. Les contrôles vérifient {p3['input_events']} lignes en entrée, {p3['joined_rows']} après jointure et {p3['silver_rows']} relues en Parquet. Les champs obligatoires et les valeurs métier sont contrôlés avant écriture.")
paragraph("Le résultat nettoyé est écrit en Parquet Snappy sous s3a://lake/silver/orders_history/, partitionné par city. L'inventaire enregistré contient les six partitions Market-1 à Market-6 et un marqueur _SUCCESS.")
heading("Lecture de explain(True)")
code("Parsed Logical Plan : Join UsingJoin(Inner, [restaurant_id])\nAnalyzed Logical Plan : resolution des colonnes et des types\nOptimized Logical Plan : projections et filtres isnotnull\nPhysical Plan : BroadcastHashJoin [...], Inner, BuildRight\n               +- BroadcastExchange\n                  +- FileScan json [restaurants...]")
paragraph("Catalyst résout les types, simplifie les projections et applique les filtres sur les clés. Le plan physique diffuse le petit référentiel avec BroadcastHashJoin. broadcast est explicitement demandé dans le script et justifié par les 200 lignes du référentiel. La sortie intégrale est conservée dans results/part3_explain_join.txt.")
heading("UDF et expression native")
paragraph("distance_band retourne court en dessous de 2 km, moyen de 2 à 5 km inclus et long au-delà de 5 km. Une distance nulle conserve null. Les cas null, 1,99, 2, 5 et 5,01 km sont testés pour les deux versions. Les 50 000 distances du jeu principal sont inconnues. Le benchmark reflète donc principalement le traitement des valeurs nulles.")
paragraph("when/otherwise évite les échanges Python/JVM et reste visible par Catalyst. L'agrégation sur la bande calculée force son évaluation pendant la mesure.")

page()
title("SQL | CA par catégorie et marché")
paragraph("Après jointure au référentiel, le filtre DELIVERED et l'agrégation par city et category produisent les 79 groupes ci-dessous. Montants exprimés en USD et doublons conservés.")
rows = p3['revenue_by_category']
half = (len(rows) + 1) // 2
paired = []
for index in range(half):
    left = rows[index]
    right = rows[index + half] if index + half < len(rows) else None
    paired.append([left['city'].replace('Market-', 'M'), left['category'], money(left['revenue_usd'])] + ([right['city'].replace('Market-', 'M'), right['category'], money(right['revenue_usd'])] if right else ['', '', '']))
table(["Marché", "Catégorie", "CA USD", "Marché", "Catégorie", "CA USD"], paired, [42, 132, 75, 43, 132, 75], compact=True)
paragraph("M1 à M6 désignent Market-1 à Market-6. Source complète dans results/part3_sql.json, clé revenue_by_category.", True)

page()
title("Mesures et reproductibilité")
heading("Comparaison sur la même entrée JSON")
table(["Calcul", "Trois mesures (secondes)", "Médiane (s)"], [[name, ' / '.join(f'{x:.3f}' for x in value['seconds']), f"{value['median_seconds']:.3f}"] for name, value in p3['benchmarks'].items()], [100, 280, 119])
paragraph("Protocole enregistré avec quatre cœurs d'Executors, une chauffe puis trois actions chronométrées, ordre décalé entre répétitions et aucun cache() explicite. Les caches système, JVM et S3 peuvent rester chauds. Le volume local et les distances nulles limitent la portée de la comparaison. Les premières actions incluent des coûts de démarrage distincts.")
table(["API", "Typage et optimisation"], [
    ["RDD", "Objets Python dynamiques, transformations explicites et absence d'optimisation relationnelle Catalyst."],
    ["DataFrame / SQL", "Colonnes avec schéma, optimisation Catalyst, exécution JVM et optimisations Tungsten avec génération de code."],
    ["Dataset[T]", "API typée Scala/Java avec encodeurs et moteur SQL. Comparaison théorique, cette API typée est absente de PySpark."],
], [115, 384])
heading("Lancement et validation")
code("# Depuis la racine du depot, Docker Desktop demarre\n.\\jalon-1\\run.ps1 -Build")
paragraph("Le script prépare les données, démarre les services et exécute les parties 1 à 3, la validation et la collecte des preuves. Un accès réseau est nécessaire lors de la première préparation du dataset et de la construction des images. Les versions sont enregistrées dans results/versions.json.")
paragraph("La validation indépendante Python porte sur les montants, paniers moyens, top 5, catégories, intégrité du référentiel et classes de distance. Les assertions Spark vérifient aussi la relecture Parquet. Le statut enregistré est PASS. Ce rapport reprend cette exécution sauvegardée du 14 novembre.")
heading("Vérification des preuves d'interface")
paragraph("Le cluster a été redémarré le 28 novembre 2026. Le Master affiche deux Workers actifs et quatre cœurs. Le History Server restitue les jobs, DAG et stages des applications DoorDash du 14 novembre. MinIO montre le bucket lake, les six partitions city=Market-1 à city=Market-6 et les fichiers Parquet écrits le 14 novembre. Les huit captures du dossier evidence/ ont été actualisées.")
paragraph("Les mesures restent celles de l'exécution enregistrée du 14 novembre. Les captures du 28 novembre consultent cette exécution et les objets conservés dans MinIO. La date d'une capture et la date d'exécution sont ainsi documentées séparément.", True)
paragraph("Références du dépôt dans DATASET.md et results/. Source déclarée par le manifeste, DoorDash ETA Prediction v1 sur Kaggle, dharun4772/doordash-eta-prediction. Documentation Apache Spark 3.5.6, Cluster Mode Overview, RDD Programming Guide et Spark SQL Guide. Cahier des charges du projet, sections 3.1 à 3.3.", True)


def screenshot(filename, caption):
    picture = Image(str(ROOT / "evidence" / filename))
    picture.drawHeight = 499 * picture.imageHeight / picture.imageWidth
    picture.drawWidth = 499
    story.append(picture)
    paragraph(caption, small=True)
    story.append(Spacer(1, 14))
    markdown.append(f"![{caption}](../evidence/{filename})\n")


page()
title("Preuves | Cluster et bucket")
paragraph("Captures réalisées le 28 novembre 2026. Les originaux sont conservés dans evidence/.")
screenshot("01-spark-master.png", "Figure 1 - Spark Master, deux Workers ALIVE et quatre cœurs disponibles après redémarrage du cluster.")
screenshot("02-minio-lake.jpg", "Figure 2 - Console MinIO, bucket lake accessible. Ce stockage partagé contient également les sorties du jalon 2.")

page()
title("Preuves | DAG et stages Spark")
paragraph("History Server, exécution DoorDash du 14 novembre. Application RDD app-20261114105804-0001 et application SQL app-20261114105828-0002.")
screenshot("04-rdd-dag.png", "Figure 3 - Job 0 RDD réussi, deux stages avec quatre tâches chacun. Le shuffle écrit puis relit 1 424 octets.")
screenshot("05-dataframe-dag.png", "Figure 4 - Job 0 DataFrame réussi, Scan JSON, WholeStageCodegen et Exchange. Un stage de quatre tâches est visible. Le plan SQL complet englobe plusieurs jobs et les étapes AQE.")

page()
title("Preuves | Parquet dans MinIO")
paragraph("Sortie batch s3a://lake/silver/orders_history/. Captures du 28 novembre, objets écrits le 14 novembre.")
screenshot("06-minio-partitions.jpg", "Figure 5 - Les six partitions city=Market-1 à city=Market-6 et le marqueur _SUCCESS sont visibles.")
screenshot("08-minio-parquet.jpg", "Figure 6 - Quatre fichiers Snappy Parquet dans city=Market-1. Les noms et les tailles correspondent à l'inventaire enregistré.")


def footer(canvas, document):
    canvas.setFillColor(navy)
    canvas.setFont("Helvetica", 7)
    canvas.drawString(48, 24, "Mohamed Ait kajate - Yasser El Yemni | Jalon 1 | DoorDash | 28/11/2026")
    canvas.drawRightString(A4[0] - 48, 24, str(document.page))


OUT.mkdir(exist_ok=True)
SimpleDocTemplate(str(OUT / "rapport-jalon1.pdf"), pagesize=A4, rightMargin=48, leftMargin=48, topMargin=40, bottomMargin=42, title="Jalon 1 - Cluster et analyses batch", author="Mohamed Ait kajate et Yasser El Yemni").build(story, onFirstPage=footer, onLaterPages=footer)
(OUT / "rapport-jalon1.md").write_text("\n".join(markdown), encoding="utf-8")
