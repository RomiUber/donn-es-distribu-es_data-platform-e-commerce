"""Recalcule indépendamment les trois indicateurs et compare les tables Gold."""
import argparse
from pyspark.sql import SparkSession, functions as F

parser = argparse.ArgumentParser()
parser.add_argument('--base', default='/projet/donnees_lakehouse')
args = parser.parse_args()

spark = (SparkSession.builder.appName('verification-indicateurs')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.shuffle.partitions', '8')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
base = args.base.rstrip('/')
for table in ['commandes', 'paiements', 'interactions']:
    spark.read.format('delta').load(f'{base}/silver/{table}').createOrReplaceTempView(table)
queries = {
    'ventes_journalieres': """
        SELECT CAST(c.date_commande AS DATE) AS jour, SUM(c.montant) AS chiffre_affaires,
               COUNT(*) AS commandes_payees
        FROM commandes c WHERE c.statut = 'payee' AND EXISTS
          (SELECT 1 FROM paiements p WHERE p.order_id = c.order_id AND p.statut = 'valide')
        GROUP BY CAST(c.date_commande AS DATE)
    """,
    'commandes_journalieres': """
        SELECT CAST(date_commande AS DATE) AS jour, COUNT(*) AS nombre_commandes
        FROM commandes GROUP BY CAST(date_commande AS DATE)
    """,
    'popularite_produits': """
        SELECT product_id, categorie, COUNT(*) AS nombre_interactions
        FROM interactions GROUP BY product_id, categorie
    """,
}
for nom, sql in queries.items():
    attendu = spark.sql(sql)
    produit = spark.read.format('delta').load(f'{base}/gold/{nom}').select(*attendu.columns)
    differences = attendu.exceptAll(produit).count() + produit.exceptAll(attendu).count()
    print(f'CONTROLE {nom}: differences={differences}', flush=True)
    assert differences == 0, f'Indicateur incohérent : {nom}'
print('INDICATEURS_VERIFIES', flush=True)
spark.stop()
