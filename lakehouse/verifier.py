"""Contrôles de volumes et démonstration de lecture d'une version Delta."""
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName('verification-lakehouse')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.shuffle.partitions', '8')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
base = '/projet/donnees_lakehouse'
for nom in ['clients', 'produits', 'interactions', 'commandes', 'lignes_commande', 'paiements']:
    n = [spark.read.format('delta').load(f'{base}/{couche}/{nom}').count()
         for couche in ['bronze', 'silver', 'rejets']]
    print(f'VOLUMES {nom}: bronze={n[0]} silver={n[1]} rejets={n[2]} total_ok={n[0] == n[1] + n[2]}', flush=True)
    assert n[0] == n[1] + n[2], f'Volumes incohérents pour {nom}'
for nom in ['ventes_journalieres', 'commandes_journalieres', 'popularite_produits']:
    print(f'GOLD {nom}', flush=True)
    spark.read.format('delta').load(f'{base}/gold/{nom}').show(3, truncate=False)

# Créer une nouvelle version sans changer la valeur métier d'un client existant.
table = f'{base}/silver/clients'
avant = spark.sql(f'DESCRIBE HISTORY delta.`{table}`').select('version').first()[0]
spark.sql(f"UPDATE delta.`{table}` SET ville = ville WHERE user_id = 'U000001'")
apres = spark.sql(f'DESCRIBE HISTORY delta.`{table}`').select('version').first()[0]
ancien = spark.read.format('delta').option('versionAsOf', avant).load(table).filter("user_id = 'U000001'").select('ville').first()
actuel = spark.read.format('delta').load(table).filter("user_id = 'U000001'").select('ville').first()
print(f'VERSIONNEMENT avant={avant} apres={apres} ancienne_ville={ancien} ville_actuelle={actuel}', flush=True)
assert apres > avant and ancien == actuel
spark.stop()
