"""Comparaisons Spark reproductibles sur les tables Silver existantes."""
import json
import os
import statistics
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path('/projet')
LOGS = ROOT / 'donnees_lakehouse' / 'spark_eventlogs'
OUT = ROOT / 'resultats' / 'spark_batch'
LOGS.mkdir(parents=True, exist_ok=True)
OUT.mkdir(parents=True, exist_ok=True)
event_dir = LOGS / f'run_{time.time_ns()}'
event_dir.mkdir()
spark = (SparkSession.builder.appName('benchmark-ecommerce-batch')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.adaptive.enabled', 'false')
         .config('spark.sql.autoBroadcastJoinThreshold', '-1')
         .config('spark.sql.shuffle.partitions', '8')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', event_dir.as_uri())
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
interactions = spark.read.format('delta').load(str(ROOT / 'donnees_lakehouse/silver/interactions')).select('event_id', 'product_id')
produits = spark.read.format('delta').load(str(ROOT / 'donnees_lakehouse/silver/produits')).select('product_id', 'categorie')
record = {'configuration': {'master': 'local[2]', 'spark': spark.version, 'shuffle_partitions': 8,
                            'aqe': False, 'auto_broadcast': False, 'repetitions': 3}, 'essais': []}
plans = []


def joindre(df, broadcast):
    dim = F.broadcast(produits) if broadcast else produits
    return df.join(dim, 'product_id').groupBy('categorie').count()


def skew_compter(df, sale):
    if not sale:
        return df.repartition(8, 'product_id').groupBy('product_id').count()
    return (df.withColumn('sel', F.pmod(F.xxhash64('event_id'), F.lit(8)))
            .repartition(8, 'product_id', 'sel').groupBy('product_id', 'sel').count()
            .groupBy('product_id').agg(F.sum('count').alias('count')))


def mesurer(nom, construire):
    durees, resultat = [], None
    for i in range(3):
        # Reconstruire le DataFrame évite la réutilisation des sorties de shuffle
        # d'une précédente action sur le même objet QueryExecution.
        df = construire()
        if i == 0:
            plans.append(f'\n### {nom}\n{df._jdf.queryExecution().executedPlan().toString()}\n')
        group = f'{nom}_{i+1}'
        spark.sparkContext.setJobGroup(group, group)
        debut = time.perf_counter()
        lignes = df.collect()
        durees.append(round(time.perf_counter() - debut, 3))
        valeur = sorted([tuple(row) for row in lignes], key=lambda x: str(x[0]))
        if resultat is not None and resultat != valeur:
            raise RuntimeError(f'Resultat instable : {nom}')
        resultat = valeur
        print(f'ESSAI {group}: {durees[-1]} s', flush=True)
    spark.sparkContext.setJobGroup('', '')
    record['essais'].append({'nom': nom, 'durees_s': durees, 'mediane_s': statistics.median(durees)})
    return resultat


for nom, donnees in [('demi', interactions.filter(F.pmod(F.xxhash64('event_id'), F.lit(2)) == 0)), ('total', interactions)]:
    spark.sparkContext.setJobGroup(f'volume_{nom}', 'Mesure du volume')
    record['configuration'][f'volume_{nom}'] = donnees.count()
    ref = mesurer(f'jointure_{nom}_reference', lambda: joindre(donnees, False))
    opt = mesurer(f'jointure_{nom}_broadcast', lambda: joindre(donnees, True))
    assert ref == opt, f'Jointures non équivalentes pour {nom}'

des = interactions.withColumn('product_id', F.when(F.pmod(F.xxhash64('event_id'), F.lit(10)) < 4,
                                                      F.lit('PRODUIT_CHAUD')).otherwise(F.col('product_id')))
spark.sparkContext.setJobGroup('distribution_skew', 'Répartition des clés')
record['configuration']['lignes_produit_chaud'] = des.filter(F.col('product_id') == 'PRODUIT_CHAUD').count()
mesurer('skew_donnees_initiales', lambda: skew_compter(interactions, False))
ref = mesurer('skew_desequilibre_reference', lambda: skew_compter(des, False))
opt = mesurer('skew_desequilibre_salage', lambda: skew_compter(des, True))
assert ref == opt, 'Agrégations skew non équivalentes'
record['equivalence'] = 'Jointures et agrégations skew comparées : résultats identiques.'
record['eventlog_local'] = str(event_dir)
(OUT / 'plans_physiques.txt').write_text('\n'.join(plans), encoding='utf-8')
spark.stop()

# Associer les tâches aux groupes de jobs et agréger les métriques du journal Spark.
groupes = {}
stages = {}
for fichier in event_dir.glob('*'):
    if not fichier.is_file() or fichier.name.startswith('.'):
        continue
    with fichier.open(encoding='utf-8') as f:
        for ligne in f:
            event = json.loads(ligne)
            if event.get('Event') == 'SparkListenerJobStart':
                groupe = (event.get('Properties') or {}).get('spark.jobGroup.id')
                for stage in event.get('Stage IDs', []):
                    stages[stage] = groupe
            elif event.get('Event') == 'SparkListenerTaskEnd':
                groupe = stages.get(event.get('Stage ID'))
                if not groupe:
                    continue
                metrics = event.get('Task Metrics') or {}
                info = event.get('Task Info') or {}
                g = groupes.setdefault(groupe, {'shuffle_read_octets': 0, 'shuffle_write_octets': 0, 'durees_taches_ms': []})
                sh = metrics.get('Shuffle Read Metrics') or {}
                g['shuffle_read_octets'] += sh.get('Remote Bytes Read', 0) + sh.get('Local Bytes Read', 0)
                g['shuffle_write_octets'] += (metrics.get('Shuffle Write Metrics') or {}).get('Shuffle Bytes Written', 0)
                if info.get('Finish Time') and info.get('Launch Time'):
                    g['durees_taches_ms'].append(info['Finish Time'] - info['Launch Time'])
for essai in record['essais']:
    essai['metriques_par_repetition'] = []
    for i in range(1, 4):
        g = groupes.get(f"{essai['nom']}_{i}", {})
        durations = g.pop('durees_taches_ms', [])
        g['nombre_taches'] = len(durations)
        g['tache_mediane_ms'] = statistics.median(durations) if durations else None
        g['tache_max_ms'] = max(durations) if durations else None
        essai['metriques_par_repetition'].append(g)
(OUT / 'resultats.json').write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding='utf-8')
print('BENCHMARK_TERMINE', flush=True)
