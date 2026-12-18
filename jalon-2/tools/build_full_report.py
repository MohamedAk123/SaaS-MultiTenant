"""Build the project report (report/rapport-projet.pdf and .md) from saved evidence.

Structure : page de titre et sommaire, introduction, architecture et données, une section
par partie du cahier des charges, application SaaS, reproductibilité, limites et conclusion.
Every figure comes from a saved result file; nothing is recomputed here.
"""
import json
from collections import Counter
from pathlib import Path
from xml.sax.saxutils import escape
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.pagesizes import A4
from reportlab.platypus import (BaseDocTemplate, PageTemplate, Frame, Paragraph, Spacer, Table, TableStyle,
                                PageBreak, Preformatted, Image, KeepTogether, CondPageBreak)
from reportlab.platypus.tableofcontents import TableOfContents
from reportlab.graphics.shapes import Drawing, Rect, String, Line, Polygon
from reportlab.graphics import renderSVG

ROOT = Path(__file__).resolve().parents[1]
BATCH = ROOT.parent / 'jalon-1'
OUT = ROOT.parent / 'report'; OUT.mkdir(exist_ok=True)
E = ROOT / 'evidence'; E.mkdir(exist_ok=True)
AUTHORS = 'Mohamed Ait kajate et Yasser El Yemni'


def load(p): return json.loads((ROOT / p).read_text(encoding='utf-8'))
def load_batch(p): return json.loads((BATCH / p).read_text(encoding='utf-8'))


m = load('data/generation_manifest.json'); p1 = load_batch('results/part1_cluster.json')
p2 = load_batch('results/part2_rdd.json'); p3 = load_batch('results/part3_sql.json')
sv = load('results/jalon2/latest.json'); metrics = load('results/jalon2/streaming-metrics.json')
gf = load('results/graphframes.json'); gv = load('results/graph_validation.json')
stages = load_batch('results/execution_metrics.json'); history = load('results/jalon2/delta-history.json')
gold = load('results/jalon2/gold-sample.json'); progress = load('results/jalon2/progress-proof.json')
exp = [json.loads(x) for x in (ROOT / 'results/jalon2/restart-experiment.jsonl').read_text().splitlines()]
gx = []; times = []
for file in (ROOT / 'results/graphx_results').glob('part-*.json'): gx.extend(json.loads(x) for x in file.read_text().splitlines())
for file in (ROOT / 'results/graphx_timings').glob('part-*.json'): times.extend(json.loads(x) for x in file.read_text().splitlines())

# ------------------------------------------------------------------ styles
S = getSampleStyleSheet(); navy = colors.HexColor('#17324d'); teal = colors.HexColor('#00838f'); grey = colors.HexColor('#5b6b7a')
S.add(ParagraphStyle(name='Cover', fontName='Helvetica-Bold', fontSize=22, leading=27, textColor=navy, spaceAfter=6))
S.add(ParagraphStyle(name='CoverSub', fontName='Helvetica', fontSize=11.5, leading=15, textColor=teal, spaceAfter=12))
S.add(ParagraphStyle(name='Meta', fontName='Helvetica', fontSize=9, leading=13, textColor=navy))
S.add(ParagraphStyle(name='H1', fontName='Helvetica-Bold', fontSize=13.5, leading=17, textColor=navy, spaceBefore=12, spaceAfter=6, keepWithNext=1))
S.add(ParagraphStyle(name='H2', fontName='Helvetica-Bold', fontSize=10.5, leading=13, textColor=teal, spaceBefore=7, spaceAfter=4, keepWithNext=1))
S.add(ParagraphStyle(name='TocTitle', fontName='Helvetica-Bold', fontSize=11, leading=14, textColor=teal, spaceBefore=10, spaceAfter=4))
S.add(ParagraphStyle(name='BodyX', fontName='Helvetica', fontSize=9.2, leading=12.8, spaceAfter=6, alignment=4))
S.add(ParagraphStyle(name='SmallX', fontName='Helvetica', fontSize=7.4, leading=9.6, textColor=navy))
S.add(ParagraphStyle(name='Caption', fontName='Helvetica-Oblique', fontSize=7.4, leading=9.5, textColor=grey, alignment=1, spaceAfter=7))
S.add(ParagraphStyle(name='CodeX', fontName='Courier', fontSize=7, leading=8.8, spaceAfter=6, leftIndent=6,
                     backColor=colors.HexColor('#f4f7fb'), borderPadding=4))
story = []; md = []; counters = {'h1': 0, 'h2': 0, 'fig': 0, 'tab': 0}


def h1(s):
    counters['h1'] += 1; counters['h2'] = 0
    if counters['h1'] > 1: story.append(CondPageBreak(170))
    text = f"{counters['h1']}. {s}"
    story.append(Paragraph(text, S['H1'])); md.append('## ' + text + '\n')


def h2(s):
    counters['h2'] += 1
    story.append(CondPageBreak(130))
    text = f"{counters['h1']}.{counters['h2']} {s}"
    story.append(Paragraph(text, S['H2'])); md.append('### ' + text + '\n')


def p(s): story.append(Paragraph(s, S['BodyX'])); md.append(s + '\n')
def code(s): story.append(Preformatted(s, S['CodeX'])); md.append('```text\n' + s + '\n```\n')


def table(headers, rows, widths, caption=None):
    data = [[Paragraph(escape(str(x)), S['SmallX']) for x in row] for row in [headers] + rows]
    t = Table(data, colWidths=widths, repeatRows=1, hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#dceef0')), ('VALIGN', (0, 0), (-1, -1), 'TOP'),
        ('LEFTPADDING', (0, 0), (-1, -1), 5), ('RIGHTPADDING', (0, 0), (-1, -1), 5), ('TOPPADDING', (0, 0), (-1, -1), 3),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 2), ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#f3f6fa')]),
        ('LINEBELOW', (0, 0), (-1, 0), 0.6, teal)]))
    parts = [t]
    if caption:
        counters['tab'] += 1
        parts.append(Paragraph(f"Tableau {counters['tab']} - {caption}", S['Caption']))
    else:
        parts.append(Spacer(1, 6))
    story.append(KeepTogether(parts))
    md.append('| ' + ' | '.join(map(str, headers)) + ' |\n| ' + ' | '.join(['---'] * len(headers)) + ' |\n'
              + '\n'.join('| ' + ' | '.join(map(str, row)) + ' |' for row in rows) + '\n')
    if caption: md.append(f"*Tableau {counters['tab']} - {caption}*\n")


def figure(flowable, caption, md_path=None):
    counters['fig'] += 1
    story.append(KeepTogether([flowable, Paragraph(f"Figure {counters['fig']} - {caption}", S['Caption'])]))
    if md_path: md.append(f"![Figure {counters['fig']} - {caption}]({md_path})\n")


def capture(name, width, caption):
    path = BATCH / 'evidence' / name
    from reportlab.lib.utils import ImageReader
    w, h = ImageReader(str(path)).getSize()
    img = Image(str(path), width=width, height=width * h / w)
    figure(img, caption, '../jalon-1/evidence/' + name)


def architecture():
    d = Drawing(499, 150)
    d.add(Rect(0, 0, 499, 150, fillColor=colors.HexColor('#f4f7fb'), strokeColor=None))
    def box(x, y, w, h, title, sub, colour):
        d.add(Rect(x, y, w, h, rx=5, ry=5, fillColor=colors.HexColor(colour), strokeColor=None))
        d.add(String(x + w / 2, y + h - 13, title, fontName='Helvetica-Bold', fontSize=7.8, fillColor=navy, textAnchor='middle'))
        for i, line in enumerate(sub):
            d.add(String(x + w / 2, y + h - 24 - 9 * i, line, fontName='Helvetica', fontSize=6.6, fillColor=grey, textAnchor='middle'))
    def arrow(x1, y1, x2, y2):
        d.add(Line(x1, y1, x2, y2, strokeColor=teal, strokeWidth=1))
        import math
        a = math.atan2(y2 - y1, x2 - x1)
        d.add(Polygon([x2, y2, x2 - 6 * math.cos(a) + 3 * math.sin(a), y2 - 6 * math.sin(a) - 3 * math.cos(a),
                       x2 - 6 * math.cos(a) - 3 * math.sin(a), y2 - 6 * math.sin(a) + 3 * math.cos(a)], fillColor=teal, strokeColor=None))
    box(8, 92, 88, 48, 'SaaS', ['Next.js + PostgreSQL', 'outbox transactionnel'], '#d6eaf8')
    box(8, 18, 88, 48, 'producer.py', ['rejeu Kaggle DoorDash', '20 événements/s'], '#d6eaf8')
    box(116, 55, 80, 48, 'Kafka (KRaft)', ['orders, saas-events', '3 partitions'], '#fce7c2')
    box(216, 55, 92, 48, 'Spark 3.5.6', ['Master + 2 Workers', 'Structured Streaming'], '#d5efeb')
    box(328, 92, 82, 48, 'MinIO lake', ['Bronze -> Silver', '-> Gold (Delta)'], '#e8e2f4')
    box(328, 18, 82, 48, 'Graphes', ['GraphFrames (PySpark)', 'GraphX (Scala)'], '#d5efeb')
    box(426, 55, 66, 48, 'Dashboard', ['Next.js', 'vue par tenant'], '#d6eaf8')
    arrow(96, 116, 116, 88); arrow(96, 42, 116, 70); arrow(196, 79, 216, 79)
    arrow(308, 90, 328, 112); arrow(308, 68, 328, 46); arrow(369, 66, 369, 92)
    arrow(410, 116, 426, 90)
    return d


def subgraph():
    d = Drawing(499, 175)
    d.add(Rect(0, 0, 499, 175, fillColor=colors.HexColor('#f4f7fb'), strokeColor=None))
    vertices = [json.loads(x) for x in (ROOT / 'data/graph_vertices.jsonl').read_text().splitlines()]
    edges = [json.loads(x) for x in (ROOT / 'data/graph_edges.jsonl').read_text().splitlines()]
    refs = [x for x in vertices if x['tenant_id'] == 'tenant-1' and x['type'] == 'resource'][:3]
    nodes = {'tenant-1:user:0': (12, 74, 'SIM-operator-0')}
    for i, role in enumerate(['analyst', 'dispatcher', 'manager']): nodes['tenant-1:role:' + role] = (180, 128 - i * 54, role)
    for i, r in enumerate(refs): nodes[r['id']] = (360, 128 - i * 54, r['label'])
    for edge in edges:
        if edge['src'] in nodes and edge['dst'] in nodes and edge['relationship'] != 'ACCESSED':
            x, y, _ = nodes[edge['src']]; xx, yy, _ = nodes[edge['dst']]
            d.add(Line(x + 115, y + 12, xx - 4, yy + 12, strokeColor=colors.HexColor('#7795a6'), strokeWidth=0.8))
            d.add(Polygon([xx - 3, yy + 12, xx - 9, yy + 15, xx - 9, yy + 9], fillColor=teal, strokeColor=None))
    for key, (x, y, label) in nodes.items():
        d.add(Rect(x, y, 115, 24, rx=4, ry=4, fillColor=colors.HexColor('#d6eaf8' if ':user:' in key else '#d5efeb' if ':role:' in key else '#fce7c2'), strokeColor=None))
        d.add(String(x + 7, y + 9, label, fontName='Helvetica', fontSize=8, fillColor=navy))
    d.add(String(130, 8, 'HAS_ROLE', fontSize=8, fillColor=teal)); d.add(String(285, 8, 'CAN_ACCESS', fontSize=8, fillColor=teal))
    d.add(String(12, 160, 'utilisateur', fontSize=7.5, fillColor=grey)); d.add(String(180, 160, 'rôles', fontSize=7.5, fillColor=grey))
    d.add(String(360, 160, 'ressources (restaurants Kaggle)', fontSize=7.5, fillColor=grey))
    renderSVG.drawToFile(d, str(E / 'graph-subgraph.svg'))
    return d


# ------------------------------------------------------------------ page de titre et sommaire
story.append(Paragraph('Plateforme Big Data pour un SaaS multi-tenant', S['Cover']))
story.append(Paragraph('Analyse des activités en temps réel avec Apache Spark, Kafka, GraphX et GraphFrames', S['CoverSub']))
md.append('# Plateforme Big Data pour un SaaS multi-tenant\n\nAnalyse des activités en temps réel avec Apache Spark, Kafka, GraphX et GraphFrames\n')
meta = [['Module', 'Écosystème Big Data 2 - EMSI - 2026/2027'], ['Binôme', AUTHORS],
        ['Jalons', 'Jalon 1 (Parties 1 à 3, batch) et Jalon 2 (Parties 4 à 6, streaming et graphes)'],
        ['Exécution de référence', '14 novembre 2026 (UTC), captures actualisées le 28 novembre 2026'],
        ['Dépôt', 'github.com/MohamedAk123/SaaS-MultiTenant'], ['Annexe', 'report/annexe-preuves.pdf : captures et preuves obligatoires']]
mt = Table([[Paragraph('<b>%s</b>' % k, S['Meta']), Paragraph(v, S['Meta'])] for k, v in meta], colWidths=[120, 379], hAlign='LEFT')
mt.setStyle(TableStyle([('LINEBELOW', (0, 0), (-1, -1), 0.3, colors.HexColor('#d5dde5')), ('TOPPADDING', (0, 0), (-1, -1), 3), ('BOTTOMPADDING', (0, 0), (-1, -1), 3)]))
story.append(mt)
md.append('\n'.join(f'- **{k}** : {v}' for k, v in meta) + '\n')
story.append(Paragraph('Sommaire', S['TocTitle']))
toc = TableOfContents()
toc.levelStyles = [ParagraphStyle(name='TOC1', fontName='Helvetica', fontSize=8.8, leading=11.5, leftIndent=8, textColor=navy)]
story.append(toc)

# ------------------------------------------------------------------ 1. introduction
h1('Introduction')
p('Le projet construit une chaîne analytique qui complète une application SaaS multi-tenant sans surcharger sa base '
  'transactionnelle. Les événements métier sont publiés dans Kafka, traités par Spark en batch puis en streaming, conservés '
  'dans un lac MinIO organisé en couches Bronze, Silver et Gold, puis restitués dans un tableau de bord Next.js. Une analyse '
  'de graphes utilisateurs-rôles-ressources, menée avec GraphFrames et GraphX, contrôle l’isolation entre tenants.')
p('Le rapport suit les six parties du cahier des charges. Chaque section présente la mise en place, les résultats mesurés et '
  'les réponses aux questions théoriques. Les captures et sorties complètes sont regroupées dans l’annexe des preuves.')

# ------------------------------------------------------------------ 2. architecture et données
story.append(PageBreak())
h1('Architecture et données')
h2('Chaîne de traitement')
figure(architecture(), 'Architecture : du SaaS au tableau de bord, en passant par Kafka, Spark et le lac MinIO.')
md.append('```text\nSaaS Next.js/PostgreSQL -> Kafka -> Spark Structured Streaming -> MinIO Bronze/Silver/Gold -> Next.js\n'
          '                                   Spark -> GraphFrames / GraphX -> gold/graph_analysis\n```\n')
p('L’environnement est décrit par Docker Compose : Kafka en mode KRaft, un Spark Master et deux Workers, MinIO, un '
  'History Server et JupyterLab. Le code est en PySpark, sauf l’analyse GraphX écrite en Scala.')
h2('Jeu de données')
p('Le flux orders rejoue le dataset public <b>DoorDash ETA Prediction (Kaggle, v1)</b> : 197 428 livraisons de 2015. La '
  'sélection retient 200 restaurants et 24 500 commandes, soit 49 000 événements CREATED et DELIVERED. Elle ajoute 1 000 '
  'doublons et 5 % de retards de 1 à 900 s (graine 2026), conformément au générateur demandé. Les montants restent en USD, '
  'city désigne un marché anonymisé (Market-1 à Market-6, un tenant par marché). Distances et coordonnées absentes restent '
  'nulles. Livreurs, clients, utilisateurs et rôles sont simulés et étiquetés comme tels (DATASET.md).')

# ------------------------------------------------------------------ 3. partie 1
h1('Partie 1 - Mise en place du cluster et positionnement')
h2('Déploiement')
p(f"La SparkSession se connecte à <b>{p1['master']}</b> : Spark {p1['spark_version']}, appName {p1['app_name']}, "
  f"defaultParallelism={p1['default_parallelism']}. Le Master annonce <b>{p1['alive_workers']} Workers actifs et "
  f"{p1['worker_cores']} cœurs</b>. Le bucket lake et le topic orders à trois partitions sont créés par bootstrap.py.")
capture('01-spark-master.png', 330, 'Interface Spark Master (port 8080) : deux Workers ALIVE, 4 cœurs, 3 Go.')
h2('Rôles des composants')
table(['Composant', 'Rôle dans ce déploiement'], [
    ['Driver (Jupyter)', 'Exécute le programme, construit le DAG, découpe en stages et en tâches, collecte les résultats.'],
    ['SparkContext', 'Point d’entrée : connexion au Cluster Manager, création des RDD, planification des jobs.'],
    ['Cluster Manager', 'Master standalone : alloue les cœurs et la mémoire des deux Workers aux applications.'],
    ['Executors', 'Processus JVM lancés sur les Workers : exécutent les tâches, conservent shuffles, caches et états.']],
    [110, 389])
h2('Limites de MapReduce corrigées par Spark')
p('<b>Matérialisation sur disque.</b> Une chaîne MapReduce écrit chaque résultat intermédiaire dans HDFS ; Spark enchaîne '
  'les transformations dans un DAG et garde les données en mémoire, ce qui sert les calculs répétés des parties 2 et 3. '
  '<b>Batch seul et latence de lancement.</b> MapReduce ne propose ni streaming ni requêtes interactives ; Spark unifie '
  'batch, SQL, streaming par micro-batches (parties 4 et 5) et graphes (partie 6) dans un même moteur.')

# ------------------------------------------------------------------ 4. partie 2
h1('Partie 2 - Traitement batch avec SparkCore (RDD)')
h2('Chiffre d’affaires et panier moyen par ville')
p('Le fichier orders_history.jsonl (50 000 lignes) est lu avec sc.textFile, parsé par json.loads et filtré sur DELIVERED. '
  'Le CA et le panier moyen sont calculés en un passage avec reduceByKey sur des couples (somme en centimes, nombre). '
  'Les doublons sont conservés à ce stade : le dédoublonnage relève de la partie 5.')
table(['Marché', 'CA (USD)', 'Livraisons', 'Panier moyen (USD)'],
      [[r['city'], f"{r['revenue_usd']:,.2f}", r['delivered_events'], f"{r['average_usd']:.2f}"] for r in p2['cities']],
      [115, 130, 125, 129], f"CA par ville - total {p2['delivered_events']:,} livraisons, {sum(r['revenue_usd'] for r in p2['cities']):,.2f} USD.")
table(['Top 5 restaurants', 'Commandes livrées'], [[r['restaurant_id'], r['delivered_events']] for r in p2['top5_restaurants']],
      [250, 249], 'Top 5 obtenu par takeOrdered(5).')
h2('Lineage, DAG et tolérance aux pannes')
code('textFile -> map(json.loads) -> filter(DELIVERED) -> map(city, (centimes, 1)) -> reduceByKey -> collect')
p('textFile, map, filter et reduceByKey sont des <b>transformations</b> paresseuses ; collect, count et takeOrdered sont des '
  '<b>actions</b> qui déclenchent les jobs. reduceByKey combine d’abord localement puis redistribue les clés : ce '
  '<b>shuffle</b> sépare le job en deux stages (Shuffle Write 1 424 o puis Shuffle Read). L’application complète compte '
  f"<b>{stages['part2']['number_of_jobs']} jobs et {stages['part2']['number_of_completed_stage_attempts']} stages</b>. "
  'Le lineage (toDebugString) garde la suite des dépendances : une partition perdue est recalculée depuis la source.')
capture('04-rdd-dag.png', 330, 'DAG du job 0 dans Spark UI : stage 0 (textFile, map) et stage 1 après le shuffle.')

# ------------------------------------------------------------------ 5. partie 3
h1('Partie 3 - Spark SQL et DataFrames')
h2('Schéma explicite, SQL et jointure')
p('Les deux fichiers sont lus avec un StructType explicite (TimestampType, DecimalType(12,2), IntegerType, DoubleType) en mode '
  'FAILFAST, sans inférence. Le CA par ville est recalculé avec l’API DataFrame puis en SQL après createOrReplaceTempView : '
  'les trois API donnent des montants identiques au centime. La jointure avec les 200 restaurants fournit le CA par '
  f"catégorie et par ville. <b>{p3['input_events']:,} lignes en entrée, {p3['joined_rows']:,} après jointure, "
  f"{p3['silver_rows']:,} relues</b> dans lake/silver/orders_history/, partitionné par city (Parquet Snappy).")
h2('UDF distance_band et version native')
p('L’UDF Python et l’expression when/otherwise renvoient court (&lt; 2 km), moyen (2 à 5 km) ou long (&gt; 5 km), '
  'vérifiées sur 1,99 / 2 / 5 / 5,01 km. La version native reste visible par Catalyst, est compilée par la génération de code '
  'Tungsten et évite la sérialisation des lignes entre la JVM et le processus Python : elle est donc plus performante.')
h2('Plan d’exécution (explain)')
code('== Optimized Logical Plan ==  Join Inner, rightHint=(strategy=broadcast) ; Filter isnotnull(restaurant_id)\n'
     '== Physical Plan ==  BroadcastHashJoin [restaurant_id], Inner, BuildRight\n'
     '                       +- BroadcastExchange <- FileScan json [restaurants]')
p('Les plans Parsed et Analyzed résolvent colonnes et types ; Catalyst ajoute les filtres isnotnull et propage le hint ; '
  'le plan physique choisit un <b>BroadcastHashJoin</b>, le référentiel de 200 lignes étant diffusé à chaque Executor.')
h2('RDD, DataFrame et Dataset')
table(['API / calcul', 'Trois mesures (s)', 'Médiane (s)'],
      [[k, ' / '.join(f'{x:.3f}' for x in v['seconds']), f"{v['median_seconds']:.3f}"] for k, v in p3['benchmarks'].items()],
      [125, 265, 109], 'Temps mesurés : même entrée, 4 cœurs, une chauffe, trois répétitions en ordre alterné.')
p('Le <b>RDD</b> manipule des objets Python opaques, sans optimiseur. Le <b>DataFrame</b> et le SQL portent un schéma : '
  'Catalyst réécrit le plan et Tungsten exécute en JVM avec génération de code, d’où une médiane plus basse. Le '
  '<b>Dataset[T]</b> ajoute le typage statique (Scala/Java) avec les mêmes optimisations ; il n’existe pas en PySpark. '
  'Sur ce petit volume, les écarts restent de l’ordre de la variance et ne constituent pas un classement universel.')

# ------------------------------------------------------------------ 6. partie 4
h1('Partie 4 - Structured Streaming depuis Kafka')
h2('Modèle source - transformation - sink')
p('producer.py --mode kafka --rate 20 publie dans orders. spark.readStream.format("kafka") lit le topic ; from_json convertit '
  'value avec le schéma de la partie 3. Le flux est une <b>table infinie</b> : chaque micro-batch y ajoute des lignes et la '
  'requête met à jour son résultat. Quatre requêtes indépendantes, chacune avec son checkpoint, alimentent la console '
  'append, la console complete (comptage ville x statut), Bronze (JSON brut et métadonnées Kafka) et Silver.')
table(['Mode de sortie', 'Ce qui est émis à chaque trigger'], [
    ['append', 'Uniquement les nouvelles lignes ; pour un agrégat, seulement les fenêtres finalisées par le watermark.'],
    ['update', 'Les lignes du résultat modifiées depuis le trigger précédent.'],
    ['complete', 'Toute la table de résultat ; réservé aux agrégations (comptage ville x statut en console).']], [100, 399])
p('<b>Micro-batch</b> (trigger(processingTime="5 seconds")) : Spark traite des lots successifs, accepte toutes les opérations '
  'avec état et permet l’exactly-once. <b>Traitement continu</b> (trigger(continuous="1 second")) : latence de l’ordre de la '
  'milliseconde, mais garantie at-least-once et opérations limitées (pas d’agrégation). Le pipeline utilise donc le micro-batch.')
h2('Micro-batches observés')
table(['Requête', 'Lots non vides', 'Trigger maximal (ms)'],
      [[k, v['nonempty_batches'], v['max_trigger_ms']] for k, v in metrics.items() if k in ['bronze', 'silver', 'raw_console', 'counts_console']],
      [190, 125, 184], 'Progression des requêtes (StreamingQueryProgress).')
h2('Watermark et événement en retard')
p('Le watermark vaut le maximum d’event_time déjà vu moins 10 minutes. Dans nos journaux, une sonde datée de 15 minutes avant '
  'ce maximum est arrivée après sa progression : elle est <b>présente en Bronze (1 ligne) et absente de Silver (0 ligne)</b>. '
  'L’événement, plus ancien que le watermark, est écarté de l’état et des agrégats. Un retard sous le seuil serait accepté.')

# ------------------------------------------------------------------ 7. partie 5
h1('Partie 5 - Pipeline de production Spark-Kafka')
h2('Nettoyage, dédoublonnage et enrichissement')
p('Silver filtre les lignes invalides, applique withWatermark("event_time", "10 minutes").dropDuplicates(["order_id", '
  '"status"]), joint le référentiel restaurants (jointure stream-static diffusée), ajoute distance_band et écrit en Parquet '
  'dans lake/silver/orders_clean/, partitionné par city et date. Les 20 doublons injectés sont écartés.')
h2('Fenêtres et couche Gold Delta Lake')
table(['Fenêtre', 'Calcul'], [
    ['Tumbling 10 min', 'Par ville : commandes créées et livrées, CA des livraisons -> lake/gold/kpi_city_10min/ (Delta).'],
    ['Sliding 10 min / 5 min', 'Par ville : taux d’annulation = CANCELLED / (DELIVERED + CANCELLED).'],
    ['Session, inactivité 5 min', 'Par courier_id : durée de session = dernière - première activité.']], [130, 369])
p(f"Résultats : <b>{sv['gold_rows']} fenêtres tumbling</b>, {sv['sliding_rows']} fenêtres sliding et {sv['session_rows']} "
  'sessions. Les fenêtres Gold correspondent exactement à une agrégation batch indépendante de Silver. Le taux '
  'd’annulation est nul car la source ne contient que des livraisons ; un test dédié vérifie le calcul avec des CANCELLED.')
table(['Version', 'Opération', 'Mode / époque', 'Lignes ajoutées'],
      [[x['version'], x['operation'], x['operationParameters'].get('outputMode', '') + ' / ' + str(x['operationParameters'].get('epochId', '')),
        x.get('operationMetrics', {}).get('numOutputRows', '')] for x in history], [65, 150, 140, 144],
      'DESCRIBE HISTORY de la table Gold relue en batch : une transaction Delta par micro-batch.')
h2('Reprise après arrêt : offsets et consumer groups')
restart = next(x for x in exp if x['phase'] == 'after_restart'); during = next(x for x in exp if x['phase'] == 'producer_during_stop')
before = load('results/jalon2/before-offsets.json'); after = load('results/jalon2/after-offsets.json')
def last_offset(entries):
    last = max(entries, key=lambda x: int(x['key'].rsplit('/', 1)[-1]))
    return 'offsets/' + last['key'].rsplit('/', 1)[-1] + '  ' + last['content'].strip().splitlines()[-1]
table(['Étape', 'Résultat observé'], [
    ['Avant arrêt', f"{sv['before_stop']} clés distinctes en Silver."],
    ['Producteur seul', f"{during['produced']} événements en {during['seconds']:.0f} s (20/s), requêtes arrêtées."],
    ['Après redémarrage', f"{sv['after_restart']} lignes = 600 + 2 400, rattrapage en {restart['recovery_seconds']:.1f} s."],
    ['Validation', f"Bronze {sv['bronze_rows']}, Silver {sv['silver_rows']} : ni perte ni doublon sur les clés (order_id, status)."]],
    [120, 379], 'Expérience d’arrêt et de reprise réellement exécutée.')
code('avant : ' + last_offset(before) + '\naprès : ' + last_offset(after))
p('Au redémarrage, la requête relit son dernier fichier checkpoints/.../offsets et reprend exactement à ces positions, '
  'indépendamment de startingOffsets. Spark gère lui-même ses offsets et ne les valide pas dans Kafka : '
  'kafka-consumer-groups.sh --describe ne montre donc aucun offset validé pour son groupe (preuve en annexe B4).')
h2('Garantie exactly-once')
p('Elle repose sur trois éléments : une <b>source rejouable</b> (Kafka conserve les messages et Spark relit une plage '
  'd’offsets), un <b>checkpoint</b> qui enregistre offsets et état avant chaque lot, et un <b>sink idempotent ou '
  'transactionnel</b> (journal _spark_metadata du sink fichier, transaction Delta par époque). Un lot rejoué après une panne '
  'n’est donc jamais validé deux fois. Le sink console n’a ni journal ni transaction : il peut réafficher un lot après reprise.')

# ------------------------------------------------------------------ 8. partie 6
h1('Partie 6 - Analyse de graphes avec GraphX et GraphFrames')
h2('Modèle du graphe multi-tenant')
p('Les 200 restaurants deviennent des ressources ; utilisateurs, rôles et droits sont générés pour l’exercice. Chaque '
  'identifiant inclut le tenant et le type (tenant-1:role:manager), puis reçoit un VertexId Long unique : aucune collision '
  'entre entreprises clientes.')
table(['Objet', 'Schéma'], [['Sommet', 'id, vertex_id (Long), tenant_id, type (user | role | resource), label, provenance'],
                            ['Arête', 'src, dst, tenant_id, relationship (HAS_ROLE | CAN_ACCESS | ACCESSED), provenance']], [90, 409])
table(['Tenant', 'Sommets', 'Arêtes', 'Ressources'], [[x['tenant_id'], x['vertices'], x['edges'], x['resources']] for x in gf['tenants']],
      [130, 123, 123, 123], f"Graphe par tenant : {gf['vertices']} sommets et {gf['edges']} arêtes au total.")
figure(subgraph(), 'Sous-graphe du tenant-1 : chaînes utilisateur -> rôle -> ressource.', '../jalon-2/evidence/graph-subgraph.svg')
h2('GraphFrames (PySpark) : motifs et degrés')
code('g.find("(u)-[ur]->(r); (r)-[rr]->(s)").filter(HAS_ROLE, CAN_ACCESS, même tenant)')
p(f"Le motif retourne <b>{gf['motifs']} chaînes utilisateur -> rôle -> ressource</b>. degrees, inDegrees et outDegrees "
  f"repèrent les rôles très connectés (manager du tenant-2 : degré 96) et l’opérateur cumulant trois rôles. Degrés en "
  f"{gf['degree_seconds']:.2f} s, motifs en {gf['motif_seconds']:.2f} s.")
h2('GraphX (Scala) : degrés, composantes et PageRank')
p('GraphAnalysis.scala relit les exports Parquet, construit pour chaque tenant un Graph(verticesRDD, edgesRDD) et calcule '
  'degrees, connectedComponents et pageRank(tol = 1e-6).')
table(['Tenant', 'Degrés (s)', 'Composantes (s)', 'PageRank (s)'],
      [[x['tenant_id'], f"{x['degree_seconds']:.3f}", f"{x['connected_components_seconds']:.3f}", f"{x['pagerank_seconds']:.3f}"]
       for x in sorted(times, key=lambda r: r['tenant_id'])], [130, 110, 130, 129], 'Temps GraphX par graphe de tenant.')
table(['Sommet (extrait)', 'Tenant', 'Degré', 'PageRank'],
      [[x['id'].replace('tenant-', 't-'), x['tenant_id'], x['degree'], f"{x['pagerank']:.5f}"] for x in sorted(gx, key=lambda r: -r['pagerank'])[:5]],
      [250, 85, 65, 99], 'Sommets les plus centraux selon PageRank.')
h2('Comparaison des deux analyses')
p(f"Sur le même graphe, <b>{gv['matched_vertices']} sommets comparés et zéro différence de degré</b>. GraphX trouve "
  f"{gv['components']} composantes connexes, une par tenant, confirmées par un parcours Python indépendant. GraphFrames "
  'offre une API déclarative sur DataFrames, optimisée par Catalyst et utilisable en PySpark ; GraphX offre des algorithmes '
  'itératifs sur RDD en Scala. Les temps n’ont pas le même périmètre (une mesure globale contre six graphes) et ne '
  'désignent pas une API plus rapide. La centralité décrit une structure ; elle ne prouve pas un accès frauduleux.')
h2('Anomalies et isolation des tenants')
rules = Counter(x['rule'] for x in gf['anomalies'])
table(['Règle d’alerte', 'Seuil', 'Cas'], [['Utilisateur cumulant des rôles', 'HAS_ROLE >= 3', rules['roles >= 3']],
                                         ['Ressource très accessible', 'CAN_ACCESS entrants >= 3', rules['incoming CAN_ACCESS >= 3']],
                                         ['Lien entre tenants', 'toute arête inter-tenant', 0]], [200, 180, 119],
      'Règles explicites et cas signalés pour revue.')
p('L’isolation est vérifiée séparément des alertes : le validateur rejette trois cas construits (arête inter-tenant, '
  'collision d’identifiant, arête orpheline) et le graphe analysé ne contient aucun lien entre tenants. Les indicateurs et '
  'motifs sont écrits dans lake/gold/graph_analysis/ (vertices, edges, motifs, anomalies, graphframes_degrees, graphx), '
  'partitionnés par tenant_id ; le tableau de bord affiche les alertes et PageRank du tenant connecté.')

# ------------------------------------------------------------------ 9. SaaS
h1('Application SaaS et tableau de bord')
code('Next.js -> transaction PostgreSQL (activity + outbox) -> Kafka saas-events (3 partitions)\n'
     '        -> Spark Structured Streaming -> Delta sur MinIO -> vue par tenant -> API Next.js -> navigateur')
p('Une session PostgreSQL (cookie HTTP-only) associe l’utilisateur à son tenant ; les routes filtrent côté serveur les '
  'fenêtres de commandes, les compteurs d’actions, d’erreurs et d’accès, et les résultats de graphes. Le service outbox '
  'publie les messages confirmés ; Spark les dédoublonne avec un watermark de 10 minutes.')
trials = []
for label, name in [('Premier traitement', 'saas-end-to-end.json'), ('Après démarrage', 'saas-warm-run.json')]:
    proof = E / name
    if proof.exists():
        recorded = json.loads(proof.read_text(encoding='utf-8-sig'))
        trials.append([label, len(recorded['events']), f"{recorded['median_ms'] / 1000:.2f}", f"{recorded['max_ms'] / 1000:.2f}"])
table(['Essai', 'Événements', 'Médiane (s)', 'Maximum (s)'], trials, [200, 85, 107, 107],
      'Latence de bout en bout : création PostgreSQL -> première réponse API contenant l’événement.')

# ------------------------------------------------------------------ 10. reproductibilité
h1('Reproductibilité')
table(['Dépendance', 'Version'], [['Spark / Scala / Python / Java', '3.5.6 / 2.12 / 3.8.10 / OpenJDK 11'],
                                  ['Kafka (KRaft) / connecteur Spark', '3.9.1 / spark-sql-kafka-0-10_2.12:3.5.6'],
                                  ['Delta Lake', 'delta-spark_2.12:3.3.2'], ['GraphFrames', '0.8.4-spark3.5-s_2.12'],
                                  ['MinIO / S3A', 'RELEASE.2025-04-22T22-12-26Z / hadoop-aws 3.3.4'],
                                  ['Tableau de bord', 'Next.js 16.4.6, PostgreSQL 16, KafkaJS 2.2.4']], [180, 319],
      'Versions compatibles utilisées.')
p('<b>GraphFrames</b> : le JAR graphframes-0.8.4-spark3.5-s_2.12 est copié dans /opt/spark/jars et ajouté au PYTHONPATH par '
  'docker/spark/Dockerfile (équivalent : --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12). <b>GraphX</b> : '
  'tools/run_graphx.sh compile GraphAnalysis.scala avec le scalac 2.12 de Spark, l’empaquette en JAR et lance '
  'spark-submit --class GraphAnalysis. Le reste se lance par les scripts PowerShell suivants.')
code('.\\run-jalon2.ps1 -Build        # cluster, données, streaming, GraphFrames, GraphX, validations\n'
     '.\\jalon-1\\run.ps1 -Build       # parties 1 à 3\n'
     '.\\run-dashboard.ps1            # tableau de bord sur http://localhost:3000')

# ------------------------------------------------------------------ 11. limites et conclusion
h1('Limites et conclusion')
p('<b>Limites.</b> Le flux rejoue un historique de 2015 bruité ; les marchés ne sont pas des villes identifiées, les '
  'montants sont en USD et les distances inconnues. Sessions et droits reposent sur des identifiants simulés. La reprise '
  'testée est un arrêt propre, non une panne en plein commit. Une machine, un broker et un Master ne démontrent pas une '
  'haute disponibilité. Les durées de trigger mesurent le calcul d’un lot, pas la latence de chaque message.')
p('<b>Conclusion.</b> La preuve de concept couvre toute la chaîne demandée : collecte Kafka, traitement distribué en batch '
  'et en streaming, lac Bronze-Silver-Gold avec Delta Lake, reprise sans perte ni doublon, analyse de graphes comparée '
  'entre GraphFrames et GraphX avec contrôle d’isolation, et restitution par tenant dans Next.js. Chaque résultat est '
  'reproductible à partir du dépôt et vérifié par des contrôles automatiques.')


# ------------------------------------------------------------------ build
class ReportDoc(BaseDocTemplate):
    def __init__(self, filename, **kw):
        super().__init__(filename, **kw)
        frame = Frame(self.leftMargin, self.bottomMargin, self.width, self.height, id='body')
        self.addPageTemplates([PageTemplate(id='page', frames=[frame], onPage=footer)])

    def afterFlowable(self, flowable):
        if isinstance(flowable, Paragraph) and flowable.style.name == 'H1':
            self.notify('TOCEntry', (0, flowable.getPlainText(), self.page))


def footer(c, doc):
    c.setStrokeColor(teal); c.line(48, 35, 547, 35); c.setFont('Helvetica', 7); c.setFillColor(navy)
    c.drawString(48, 23, 'Plateforme Big Data pour un SaaS multi-tenant | ' + AUTHORS)
    c.drawRightString(547, 23, str(doc.page))


doc = ReportDoc(str(OUT / 'rapport-projet.pdf'), pagesize=A4, leftMargin=48, rightMargin=48, topMargin=40, bottomMargin=48,
                title='Plateforme Big Data pour un SaaS multi-tenant', author='Mohamed Ait kajate, Yasser El Yemni')
doc.multiBuild(story)
(OUT / 'rapport-projet.md').write_text('\n'.join(md), encoding='utf-8')
print(OUT / 'rapport-projet.pdf')
