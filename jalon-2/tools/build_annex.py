"""Build report/annexe-preuves.pdf: the mandatory captures and proofs of section 4.1.3.

Every item comes from a saved capture or a saved command output of the 14/11/2026 run
(screenshots refreshed on 28/11/2026). Nothing is recomputed here.
"""
import json
import re
from collections import Counter
from pathlib import Path
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.platypus import (SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle,
                                PageBreak, Preformatted, Image, KeepTogether)
from reportlab.graphics.shapes import Drawing, Rect, String, Line, Polygon

ROOT = Path(__file__).resolve().parents[1]
BATCH = ROOT.parent / 'jalon-1'
OUT = ROOT.parent / 'report'
E2 = ROOT / 'evidence'
E1 = BATCH / 'evidence'
WIDTH = 499

S = getSampleStyleSheet()
navy = colors.HexColor('#17324d'); teal = colors.HexColor('#00838f')
S.add(ParagraphStyle(name='T', fontName='Helvetica-Bold', fontSize=18, leading=22, textColor=navy, spaceAfter=10))
S.add(ParagraphStyle(name='H', fontName='Helvetica-Bold', fontSize=11, leading=14, textColor=teal, spaceBefore=8, spaceAfter=5))
S.add(ParagraphStyle(name='B', fontName='Helvetica', fontSize=8.5, leading=11.5, spaceAfter=5))
S.add(ParagraphStyle(name='Sm', fontName='Helvetica', fontSize=7.5, leading=9.5, textColor=navy))
S.add(ParagraphStyle(name='C', fontName='Courier', fontSize=6.2, leading=7.4, spaceAfter=6,
                     backColor=colors.HexColor('#f4f7fb'), borderPadding=4))
story = []


def text(path, encoding='utf-8'):
    return Path(path).read_text(encoding=encoding)


def load(path):
    return json.loads(text(path))


def title(s): story.append(Paragraph(s, S['T']))
def h(s): story.append(Paragraph(s, S['H']))
def p(s): story.append(Paragraph(s, S['B']))


def code(lines, width=132):
    if isinstance(lines, str):
        lines = lines.splitlines()
    clipped = [l if len(l) <= width else l[:width - 1] + '~' for l in lines]
    story.append(Preformatted('\n'.join(clipped), S['C']))


def image(path, caption):
    reader = ImageReader(str(path)); w, hgt = reader.getSize()
    story.append(KeepTogether([Image(str(path), width=WIDTH, height=WIDTH * hgt / w),
                               Paragraph(caption, S['Sm']), Spacer(1, 8)]))


def table(headers, rows, widths):
    data = [[Paragraph(str(x), S['Sm']) for x in row] for row in [headers] + rows]
    t = Table(data, colWidths=widths, repeatRows=1, hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#dceef0')),
        ('VALIGN', (0, 0), (-1, -1), 'TOP'), ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#f3f6fa')]),
        ('LINEBELOW', (0, 0), (-1, 0), 0.6, teal), ('TOPPADDING', (0, 0), (-1, -1), 3), ('BOTTOMPADDING', (0, 0), (-1, -1), 3)]))
    story.extend([t, Spacer(1, 8)])


# ---------------------------------------------------------------- index
title('Annexe | Captures et preuves obligatoires')
p('Projet SaaS multi-tenant - Écosystème Big Data 2 - Binôme : Mohamed Ait kajate et Yasser El Yemni. '
  'Cette annexe regroupe les preuves exigées par la section 4.1 (point 3) du cahier des charges. Les captures d’écran '
  'proviennent des interfaces Spark et MinIO ; les autres pièces sont les sorties enregistrées des commandes et '
  'requêtes de l’exécution du 14 novembre 2026 (fichiers sources indiqués sous chaque pièce).')
table(['Preuve exigée', 'Pièce', 'Fichier source'], [
    ['Spark Master UI, deux Workers actifs', 'A1', 'jalon-1/evidence/01-spark-master.png'],
    ['Bucket lake dans MinIO', 'A2', 'jalon-1/evidence/02-minio-lake.jpg'],
    ['DAG et stages Spark UI (Partie 2)', 'A3, A4', 'jalon-1/evidence/04-rdd-dag.png, results/part2_lineage.txt'],
    ['DAG et stages Spark UI (Partie 3)', 'A5, A6', 'jalon-1/evidence/05-dataframe-dag.png, 07-sql-plan.png'],
    ['Sortie de explain(True) (Partie 3)', 'A7', 'jalon-1/results/part3_explain_join.txt'],
    ['Parquet partitionné par city dans MinIO', 'A8', 'jalon-1/evidence/06-minio-partitions.jpg, 08-minio-parquet.jpg'],
    ['Sink console, plusieurs micro-batches (Partie 4)', 'B1', 'jalon-2/evidence/streaming-console.txt'],
    ['mc ls --recursive local/lake/ (Bronze, Silver, Gold)', 'B2', 'jalon-2/evidence/mc-ls-recursive.txt'],
    ['DESCRIBE HISTORY sur la table Delta Gold', 'B3', 'jalon-2/results/jalon2/delta-history.json'],
    ['kafka-consumer-groups.sh --describe, offsets, reprise', 'B4', 'jalon-2/evidence/kafka-consumer-groups.txt, results/jalon2/'],
    ['Partie 6 : modèle du graphe et sous-graphe', 'C1', 'jalon-2/results/graphframes.json, evidence/graph-subgraph.svg'],
    ['Partie 6 : motif GraphFrames et degrés', 'C2', 'jalon-2/evidence/graphframes-console.txt'],
    ['Partie 6 : résultat d’un algorithme GraphX', 'C3', 'jalon-2/evidence/graphx-console.txt'],
    ['Partie 6 : contrôle inter-tenant, comparaison des degrés', 'C4', 'jalon-2/results/graph_validation.json'],
    ['Partie 6 : exports Parquet par tenant', 'C5', 'jalon-2/evidence/mc-ls-recursive.txt'],
], [215, 45, 239])

# ---------------------------------------------------------------- A: batch
story.append(PageBreak()); title('A | Cluster et traitements batch (Parties 1 à 3)')
cluster = load(BATCH / 'results/part1_cluster.json')
image(E1 / '01-spark-master.png', f"A1 - Spark Master (port 8080) : 2 Workers ALIVE, 4 cœurs. SparkSession : Spark {cluster['spark_version']}, "
      f"master {cluster['master']}, appName {cluster['app_name']}, defaultParallelism={cluster['default_parallelism']}.")
image(E1 / '02-minio-lake.jpg', 'A2 - Console MinIO : bucket lake et couches du lac.')
story.append(PageBreak())
stages = load(BATCH / 'results/execution_metrics.json')
image(E1 / '04-rdd-dag.png', 'A3 - Spark UI, Partie 2 (RDD), job 0 : deux stages séparés par le shuffle de reduceByKey (Shuffle Write 1424 B -> Shuffle Read 1424 B).')
h('A4 - Lineage RDD (toDebugString)')
code(text(BATCH / 'results/part2_lineage.txt'))
p(f"Application Partie 2 : {stages['part2']['number_of_jobs']} jobs et {stages['part2']['number_of_completed_stage_attempts']} stages terminés. "
  'Transformations (lazy) : textFile, map, filter, reduceByKey. Actions : collect, count, takeOrdered. '
  'Le décalage « +-(4) » du lineage marque la frontière de shuffle, donc le changement de stage.')
story.append(PageBreak())
image(E1 / '05-dataframe-dag.png', 'A5 - Spark UI, Partie 3 (DataFrames / SQL) : DAG de la jointure et des agrégations.')
image(E1 / '07-sql-plan.png', 'A6 - Spark UI, onglet SQL : plan physique exécuté de la jointure.')
story.append(PageBreak())
h('A7 - explain(True) sur la jointure commandes x restaurants (extrait)')
explain = text(BATCH / 'results/part3_explain_join.txt').splitlines()
code(explain, width=134)
p('Plans Parsed et Analyzed : résolution des colonnes et du type. Optimized : Catalyst ajoute les filtres isnotnull et '
  'propage le hint broadcast. Physical : <b>BroadcastHashJoin ... Inner, BuildRight</b> avec BroadcastExchange du référentiel de 200 restaurants.')
story.append(PageBreak())
image(E1 / '06-minio-partitions.jpg', 'A8 - MinIO : lake/silver/orders_history/ partitionné par city=Market-N.')
image(E1 / '08-minio-parquet.jpg', 'A8 (suite) - Fichiers Parquet Snappy dans une partition city.')

# ---------------------------------------------------------------- B: streaming
story.append(PageBreak()); title('B | Streaming Kafka, Delta Lake et reprise (Parties 4 et 5)')
h('B1 - Sink console : micro-batches successifs (sortie enregistrée)')
console = text(E2 / 'streaming-console.txt').splitlines()
# Keep the console tables (raw append + complete counts), up to the 4th count batch.
selected, seen_count_batches = [], 0
for line in console:
    if line.startswith('EXPERIMENT') or line.startswith('+ docker') or line.startswith('+ ~'):
        continue
    if line.startswith('|city'):
        seen_count_batches += 1
    if seen_count_batches > 4 and line.startswith('Batch:'):
        break
    selected.append(line)
code(selected[:118], width=128)
p('Deux requêtes console partagent le flux : append (lignes brutes, 5 premières lignes, colonnes tronquées par « ~ ») et '
  'complete (comptage par ville et statut qui grossit à chaque lot). Le comptage complet est réémis entièrement à chaque micro-batch.')
progress = load(ROOT / 'results/jalon2/progress-proof.json')
table(['Requête raw_console : batchId', 'numInputRows', 'timestamp (UTC)'],
      [[x['batchId'], x['numInputRows'], x['timestamp']] for x in progress['raw_console'] if x['numInputRows']][:6], [170, 120, 209])

story.append(PageBreak())
h('B2 - mc ls --recursive local/lake/ (synthèse et extrait)')
lake = text(E2 / 'mc-ls-recursive.txt').splitlines()
objects = [l for l in lake if 'STANDARD' in l]
prefix = Counter()
for line in objects:
    path = line.split('STANDARD ', 1)[1]
    parts = path.split('/')
    prefix['/'.join(parts[:2]) if parts[0] != 'checkpoints' else 'checkpoints/' + parts[1]] += 1
table(['Préfixe dans lake/', 'Objets'], [[k, v] for k, v in sorted(prefix.items())], [380, 119])
wanted = ['bronze/orders_raw/run-kaggle-01/part-', 'silver/orders_clean/run-kaggle-01/city=', 'gold/kpi_city_10min/run-kaggle-01/',
          'checkpoints/run-kaggle-01/silver/offsets/']
extract = [lake[0]]
for key in wanted:
    extract += [l for l in objects if key in l][:4]
code(extract, width=134)
p(f'{len(objects)} objets au total. Bronze : JSON bruts lus dans Kafka ; Silver : Parquet partitionné city/date ; '
  'Gold : tables Delta (_delta_log) ; checkpoints : offsets, commits et état des requêtes.')

h('B3 - DESCRIBE HISTORY sur lake/gold/kpi_city_10min/')
history = load(ROOT / 'results/jalon2/delta-history.json')
table(['version', 'timestamp', 'operation', 'outputMode / epochId', 'numOutputRows', 'engineInfo'],
      [[x['version'], x['timestamp'], x['operation'],
        x['operationParameters'].get('outputMode', '') + ' / ' + str(x['operationParameters'].get('epochId', '')),
        x.get('operationMetrics', {}).get('numOutputRows', ''), x.get('engineInfo', '')] for x in history],
      [40, 85, 85, 85, 64, 140])

story.append(PageBreak())
h('B4 - Offsets, consumer groups et reprise après arrêt')
code([l for l in text(E2 / 'kafka-consumer-groups.txt').splitlines()])
code(['$ kafka-get-offsets (fin du topic orders, partition:offset)'] + text(E2 / 'kafka-end-offsets.txt').splitlines())
for label in ['before', 'after']:
    entries = load(ROOT / f'results/jalon2/{label}-offsets.json')
    last = max(entries, key=lambda x: int(x['key'].rsplit('/', 1)[-1]))
    code([f"{label} : {last['key']}", last['content'].strip().splitlines()[-1]])
experiment = [json.loads(x) for x in text(ROOT / 'results/jalon2/restart-experiment.jsonl').splitlines()]
rows = []
for x in experiment:
    detail = {k: v for k, v in x.items() if k in ('silver_rows', 'produced', 'seconds', 'recovery_seconds', 'bronze_rows',
                                                  'injected_duplicates', 'late_probe_in_bronze', 'late_probe_in_silver', 'status')}
    rows.append([x['phase'], x['utc'][:19], ', '.join(f'{k}={round(v, 3) if isinstance(v, float) else v}' for k, v in detail.items())])
table(['Phase', 'UTC', 'Mesures'], rows, [105, 95, 299])
p('Le checkpoint Silver passe de offsets/5 à offsets/11 : la requête redémarrée reprend aux offsets enregistrés, sans '
  'relire depuis le début ni sauter les 2 400 messages produits pendant l’arrêt (600 + 2 400 = 3 000 clés, aucun doublon). '
  'Spark lit Kafka avec ses propres consommateurs (groupIdPrefix jalon2) et ne valide pas d’offsets dans Kafka : '
  'kafka-consumer-groups.sh --describe ne renvoie donc aucun offset validé ; la position de reprise est celle du checkpoint.')

# ---------------------------------------------------------------- C: graphs
story.append(PageBreak()); title('C | Analyse de graphes (Partie 6)')
gf = load(ROOT / 'results/graphframes.json'); gv = load(ROOT / 'results/graph_validation.json')
h('C1 - Modèle sommets / arêtes et sous-graphe tenant-1')
table(['Objet', 'Colonnes'], [['Sommet', 'id, vertex_id (Long unique), tenant_id, type (user | role | resource), label, provenance'],
                              ['Arête', 'src, dst, tenant_id, relationship (HAS_ROLE | CAN_ACCESS | ACCESSED), provenance']], [80, 419])
vertices = [json.loads(x) for x in text(ROOT / 'data/graph_vertices.jsonl').splitlines()]
edges = [json.loads(x) for x in text(ROOT / 'data/graph_edges.jsonl').splitlines()]
d = Drawing(WIDTH, 200)
d.add(Rect(0, 0, WIDTH, 200, fillColor=colors.HexColor('#f4f7fb'), strokeColor=None))
refs = [x for x in vertices if x['tenant_id'] == 'tenant-1' and x['type'] == 'resource'][:4]
nodes = {'tenant-1:user:0': (12, 85, 'SIM-operator-0 (user)')}
for i, role in enumerate(['analyst', 'dispatcher', 'manager']):
    nodes['tenant-1:role:' + role] = (185, 140 - i * 55, role + ' (role)')
for i, r in enumerate(refs):
    nodes[r['id']] = (360, 160 - i * 45, r['label'] + ' (resource)')
for e in edges:
    if e['src'] in nodes and e['dst'] in nodes and e['relationship'] != 'ACCESSED':
        x, y, _ = nodes[e['src']]; xx, yy, _ = nodes[e['dst']]
        d.add(Line(x + 125, y + 11, xx - 4, yy + 11, strokeColor=colors.HexColor('#7795a6'), strokeWidth=0.7))
        d.add(Polygon([xx - 3, yy + 11, xx - 9, yy + 14, xx - 9, yy + 8], fillColor=teal, strokeColor=None))
for key, (x, y, label) in nodes.items():
    colour = '#d6eaf8' if ':user:' in key else '#d5efeb' if ':role:' in key else '#fce7c2'
    d.add(Rect(x, y, 125, 22, rx=4, ry=4, fillColor=colors.HexColor(colour), strokeColor=None))
    d.add(String(x + 6, y + 8, label, fontName='Helvetica', fontSize=7.5, fillColor=navy))
d.add(String(140, 8, 'HAS_ROLE', fontSize=7.5, fillColor=teal)); d.add(String(310, 8, 'CAN_ACCESS', fontSize=7.5, fillColor=teal))
story.append(d)
story.append(Paragraph('Sous-graphe réel du tenant-1 (ressources = restaurants Kaggle, utilisateurs et rôles simulés).', S['Sm']))
story.append(Spacer(1, 6))
table(['Tenant', 'Sommets', 'Arêtes', 'Ressources'], [[x['tenant_id'], x['vertices'], x['edges'], x['resources']] for x in gf['tenants']],
      [140, 120, 120, 119])

story.append(PageBreak())
h("C2 - GraphFrames : motif find('(u)-[ur]->(r); (r)-[rr]->(s)') puis degrés")
code(text(E2 / 'graphframes-console.txt').splitlines())
p(f"{gf['vertices']} sommets, {gf['edges']} arêtes, {gf['motifs']} chaînes utilisateur -> rôle -> ressource ; "
  f"degrés en {gf['degree_seconds']:.3f} s, motifs en {gf['motif_seconds']:.3f} s.")
story.append(PageBreak())
h('C3 - GraphX (Scala) : degrees, connectedComponents et pageRank par tenant')
code(text(E2 / 'graphx-console.txt').splitlines())
h('C4 - Contrôle de l’isolation et comparaison des degrés')
rules = Counter(a['rule'] for a in gf['anomalies'])
table(['Contrôle', 'Résultat'], [
    ['Arêtes inter-tenant dans le graphe analysé', gf['inter_tenant_edges']],
    ['Tests négatifs rejetés par le validateur', ', '.join(gf['negative_tests_rejected'])],
    ['Sommets comparés GraphX / GraphFrames', gv['matched_vertices']],
    ['Différences de degré', gv['degree_mismatches']],
    ['Composantes connexes (= tenants)', f"{gv['components']} (contrôle DFS indépendant : {gv['components_match_independent_DFS']})"],
    ['PageRank strictement positif', gv['pagerank_positive']],
    ['Alertes : rôles >= 3 / CAN_ACCESS entrants >= 3', f"{rules['roles >= 3']} / {rules['incoming CAN_ACCESS >= 3']}"],
], [270, 229])
story.append(PageBreak())
h('C5 - Exports Parquet sous lake/gold/graph_analysis/ (partitionnés par tenant_id)')
graph_lines = [l for l in objects if 'gold/graph_analysis/' in l]
code([l.replace("STANDARD gold/graph_analysis/", "gold/graph_analysis/") for l in graph_lines], width=134)

doc = SimpleDocTemplate(str(OUT / 'annexe-preuves.pdf'), pagesize=A4, leftMargin=48, rightMargin=48, topMargin=38, bottomMargin=48,
                        title='SaaS multi-tenant - Annexe des preuves', author='Mohamed Ait kajate, Yasser El Yemni')


def footer(c, doc):
    c.setStrokeColor(teal); c.line(48, 35, 547, 35); c.setFont('Helvetica', 7); c.setFillColor(navy)
    c.drawString(48, 23, 'SaaS multi-tenant | Annexe des captures et preuves'); c.drawRightString(547, 23, str(doc.page))


doc.build(story, onFirstPage=footer, onLaterPages=footer)
print(OUT / 'annexe-preuves.pdf')
