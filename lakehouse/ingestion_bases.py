"""Charge un export des bases en Bronze Delta, sans modifier les tables existantes."""
import argparse
import hashlib
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--export', required=True, help='Dossier d’export vu depuis le conteneur Spark')
parser.add_argument('--sortie', default='/projet/donnees_lakehouse/bronze_bases')
args = parser.parse_args()
source = Path(args.export)
manifest = json.loads((source / 'manifest.json').read_text(encoding='utf-8'))
run_id = manifest['extraction_id']
spark = (SparkSession.builder.appName('bronze-exports-bases')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.shuffle.partitions', '8')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
resultats = {'extraction_id': run_id, 'tables': {}}
cles = {'cassandra_interactions': ['user_id', 'jour', 'event_ts', 'event_id'],
        'cockroachdb_commandes': ['order_id'], 'cockroachdb_lignes_commande': ['order_id', 'numero_ligne'],
        'cockroachdb_paiements': ['payment_id']}
for nom, info in manifest['tables'].items():
    fichier = source / info['fichier']
    sha = hashlib.sha256()
    with fichier.open('rb') as f:
        for bloc in iter(lambda: f.read(1024 * 1024), b''):
            sha.update(bloc)
    if sha.hexdigest() != info['sha256']:
        raise ValueError(f'Empreinte incorrecte : {fichier}')
    brut = (spark.read.option('header', 'true').option('inferSchema', 'false')
            .option('nullValue', r'\N').option('emptyValue', '').csv(str(fichier)))
    if brut.columns != info['colonnes']:
        raise ValueError(f'Colonnes inattendues : {nom}')
    destination = f'{args.sortie}/{nom}/{run_id}'
    output = (brut.withColumn('_base_source', F.lit(info['base_source']))
              .withColumn('_table_source', F.lit(info['table_source']))
              .withColumn('_extraction_id', F.lit(run_id))
              .withColumn('_extraction_utc', F.lit(info['snapshot_utc']))
              .withColumn('_fichier_sha256', F.lit(info['sha256']))
              .withColumn('_ingestion_utc', F.current_timestamp()))
    output.write.format('delta').mode('errorifexists').save(destination)
    bronze = spark.read.format('delta').load(destination).select(*info['colonnes'])
    n = bronze.count()
    distincts = bronze.select(*cles[nom]).distinct().count()
    differences = brut.exceptAll(bronze).count() + bronze.exceptAll(brut).count()
    if n != info['lignes_exportees'] or differences or distincts != n:
        raise RuntimeError(f'Contrôle échoué : {nom}, lignes={n}, distinctes={distincts}, différences={differences}')
    resultats['tables'][nom] = {'lignes_exportees': info['lignes_exportees'], 'lignes_bronze': n,
                                 'cles_distinctes': distincts, 'differences_csv_bronze': differences,
                                 'lignes_source_sql': info['lignes_source_sql'],
                                 'destination': destination, 'sha256': info['sha256']}
    print(f'CONTROLE {nom} lignes={n} cles={distincts} differences={differences}', flush=True)
rapport = Path('/projet/resultats/exports_bases')
rapport.mkdir(parents=True, exist_ok=True)
(rapport / f'{run_id}.json').write_text(json.dumps(resultats, indent=2, ensure_ascii=False), encoding='utf-8')
print('INGESTION_TERMINEE', run_id, flush=True)
spark.stop()
