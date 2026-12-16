"""Contrôle ponctuel des sorties Delta après arrêt du streaming."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName('verification-streaming')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '4')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
base = '/projet/donnees_streaming'
out = Path('/projet/resultats/streaming')
out.mkdir(parents=True, exist_ok=True)
read = lambda path: spark.read.format('delta').load(f'{base}/{path}')
brut = read('bronze/archive_kafka')
clics = read('silver/clics_valides')
payments = read('silver/paiements_valides')
stats = {'brut_par_topic': {r['topic']: r['count'] for r in brut.groupBy('topic').count().collect()},
         'brut_lignes': brut.count(),
         'brut_offsets_distincts': brut.select('topic', 'partition', 'offset').distinct().count(),
         'silver_clics': clics.count(), 'silver_clics_ids_distincts': clics.select('event_id').distinct().count(),
         'silver_paiements': payments.count(), 'silver_paiements_ids_distincts': payments.select('payment_id').distinct().count()}
for identifiant in ['TEST-ETAPE9-DOUBLON', 'TEST-ETAPE9-INVALIDE', 'TEST-ETAPE9-TARDIF']:
    stats[identifiant] = {
        'bronze': brut.filter(F.col('valeur_json').contains(identifiant)).count(),
        'silver': clics.filter(F.col('event_id') == identifiant).count()}
stats['TEST-ETAPE9-PAIEMENT'] = {
    'bronze': brut.filter(F.col('valeur_json').contains('TEST-ETAPE9-PAIEMENT')).count(),
    'silver': payments.filter(F.col('payment_id') == 'TEST-ETAPE9-PAIEMENT').count()}
for table in ['clics_par_produit_1min', 'paiements_5min']:
    path = f'{base}/gold/{table}'
    if Path(path, '_delta_log').exists():
        data = read(f'gold/{table}')
        stats[f'gold_{table}_lignes'] = data.count()
        # C'est un délai jusqu'à l'instant de calcul, pas jusqu'au commit durable.
        lat = data.select((F.col('calcul_ts').cast('double') - F.col('dernier_envoi').cast('double')).alias('s'))
        stats[f'gold_{table}_latence_calcul_s'] = lat.agg(F.min('s').alias('min'), F.max('s').alias('max')).first().asDict()
    else:
        stats[f'gold_{table}_lignes'] = 0
(out / 'verification.json').write_text(json.dumps(stats, indent=2, ensure_ascii=False), encoding='utf-8')
print('VERIFICATION', json.dumps(stats, indent=2, ensure_ascii=False), flush=True)
assert stats['brut_lignes'] == stats['brut_offsets_distincts'], 'Offsets dupliqués en Bronze'
assert stats['TEST-ETAPE9-DOUBLON'] == {'bronze': 2, 'silver': 1}
assert stats['TEST-ETAPE9-INVALIDE'] == {'bronze': 1, 'silver': 0}
assert stats['TEST-ETAPE9-TARDIF'] == {'bronze': 1, 'silver': 0}
assert stats['TEST-ETAPE9-PAIEMENT'] == {'bronze': 2, 'silver': 1}
spark.stop()
