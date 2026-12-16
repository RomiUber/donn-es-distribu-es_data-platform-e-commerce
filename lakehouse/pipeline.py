"""Pipeline batch local Bronze -> Silver -> Gold sur tables Delta Lake."""
import argparse
from pyspark.sql import SparkSession, functions as F, Window

parser = argparse.ArgumentParser()
parser.add_argument('--source', default='/projet/donnees_brutes')
parser.add_argument('--sortie', default='/projet/donnees_lakehouse')
parser.add_argument('--bronze-bases', help='Racine des tables Bronze issues des bases')
parser.add_argument('--extraction-id', help='Identifiant de l’extraction à traiter')
args = parser.parse_args()
if bool(args.bronze_bases) != bool(args.extraction_id):
    parser.error('--bronze-bases et --extraction-id doivent être utilisés ensemble')
if args.bronze_bases and args.sortie.rstrip('/') == '/projet/donnees_lakehouse':
    parser.error('Choisir une sortie distincte avec --sortie pour préserver le lakehouse historique')
spark = (SparkSession.builder.appName('ecommerce-lakehouse')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.shuffle.partitions', '8')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
base = args.sortie.rstrip('/')


def path(couche, nom):
    return f'{base}/{couche}/{nom}'


def ecrire(df, couche, nom):
    df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(path(couche, nom))
    print(f'ECRIT {couche}/{nom}', flush=True)


def lire(couche, nom):
    return spark.read.format('delta').load(path(couche, nom))


def controle(df, condition, nom, cle=None):
    condition = F.coalesce(condition, F.lit(False))
    rejets = df.filter(~condition).withColumn('motif_rejet', F.lit('regle_de_validite'))
    valides = df.filter(condition)
    if cle:
        # Choix déterministe si plusieurs lignes valides partagent un identifiant.
        colonnes = sorted(valides.columns)
        rang = Window.partitionBy(cle).orderBy(F.to_json(F.struct(*[F.col(c) for c in colonnes])))
        valides = valides.withColumn('_rang', F.row_number().over(rang))
        doublons = valides.filter(F.col('_rang') > 1).drop('_rang').withColumn('motif_rejet', F.lit('identifiant_reemis'))
        rejets = rejets.unionByName(doublons)
        valides = valides.filter(F.col('_rang') == 1).drop('_rang')
    ecrire(rejets, 'rejets', nom)
    ecrire(valides, 'silver', nom)
    return lire('silver', nom)


def non_vide(c):
    return F.col(c).isNotNull() & (F.length(F.trim(F.col(c))) > 0)


def type_col(df, mapping):
    for nom, type_sql in mapping.items():
        df = df.withColumn(nom, F.col(nom).cast(type_sql))
    return df


jeux = ['clients', 'produits', 'interactions', 'commandes', 'lignes_commande', 'paiements']
tables_bases = {'interactions': 'cassandra_interactions', 'commandes': 'cockroachdb_commandes',
                'lignes_commande': 'cockroachdb_lignes_commande', 'paiements': 'cockroachdb_paiements'}
for nom in jeux:
    if args.bronze_bases and nom in tables_bases:
        brut = spark.read.format('delta').load(f'{args.bronze_bases}/{tables_bases[nom]}/{args.extraction_id}')
    else:
        brut = (spark.read.option('header', 'true').option('inferSchema', 'false')
                .csv(f'{args.source}/{nom}.csv'))
    brut = (brut.withColumn('_fichier_source', F.input_file_name())
            .withColumn('_date_ingestion', F.current_timestamp()))
    ecrire(brut, 'bronze', nom)

clients = controle(type_col(lire('bronze', 'clients'), {'date_inscription': 'date'}),
                   non_vide('user_id') & F.col('date_inscription').isNotNull(), 'clients', 'user_id')
produits = controle(type_col(lire('bronze', 'produits'), {'prix': 'decimal(12,2)'}),
                    non_vide('product_id') & non_vide('categorie') & (F.col('prix') > 0), 'produits', 'product_id')
commandes = type_col(lire('bronze', 'commandes'), {'montant': 'decimal(12,2)', 'date_commande': 'timestamp', 'nb_articles': 'int'})
commandes = commandes.join(clients.select('user_id').withColumn('_client_existe', F.lit(True)), 'user_id', 'left')
commandes = controle(commandes, non_vide('order_id') & F.col('_client_existe').isNotNull()
                     & (F.col('montant') >= 0) & (F.col('nb_articles') > 0)
                     & F.col('date_commande').isNotNull()
                     & F.col('statut').isin('payee', 'en_attente', 'annulee', 'remboursee'), 'commandes', 'order_id')
interactions = type_col(lire('bronze', 'interactions'), {'event_ts': 'timestamp', 'ingestion_ts': 'timestamp'})
interactions = (interactions.join(clients.select('user_id').withColumn('_client_existe', F.lit(True)), 'user_id', 'left')
                .join(produits.select('product_id', 'categorie').withColumn('_produit_existe', F.lit(True)), 'product_id', 'left')
                .join(commandes.select('order_id').withColumn('_commande_existe', F.lit(True)), 'order_id', 'left'))
interactions = controle(interactions, non_vide('event_id') & non_vide('session_id')
                        & F.col('_client_existe').isNotNull() & F.col('_produit_existe').isNotNull()
                        & F.col('event_ts').isNotNull() & F.col('ingestion_ts').isNotNull()
                        & (F.col('ingestion_ts') >= F.col('event_ts'))
                        & F.col('event_type').isin('view', 'add_to_cart', 'remove_from_cart', 'purchase')
                        & ((F.col('event_type') != 'purchase') | F.col('_commande_existe').isNotNull()), 'interactions', 'event_id')
lignes = type_col(lire('bronze', 'lignes_commande'), {'quantite': 'int', 'prix_unitaire': 'decimal(12,2)'})
lignes = (lignes.join(commandes.select('order_id').withColumn('_commande_existe', F.lit(True)), 'order_id', 'left')
          .join(produits.select('product_id').withColumn('_produit_existe', F.lit(True)), 'product_id', 'left'))
lignes = controle(lignes, F.col('_commande_existe').isNotNull() & F.col('_produit_existe').isNotNull()
                  & (F.col('quantite') > 0) & (F.col('prix_unitaire') >= 0), 'lignes_commande')
paiements = type_col(lire('bronze', 'paiements'), {'montant': 'decimal(12,2)', 'date_paiement': 'timestamp'})
paiements = paiements.join(commandes.select('order_id', F.col('montant').alias('_montant_commande'), 'date_commande'), 'order_id', 'left')
paiements = controle(paiements, non_vide('payment_id') & non_vide('moyen') & F.col('_montant_commande').isNotNull()
                     & (F.col('montant') == F.col('_montant_commande')) & (F.col('date_paiement') >= F.col('date_commande'))
                     & F.col('statut').isin('valide', 'echoue', 'en_cours', 'rembourse'), 'paiements', 'payment_id')

ventes = (commandes.filter(F.col('statut') == 'payee')
          .join(paiements.filter(F.col('statut') == 'valide').select('order_id').distinct(), 'order_id', 'left_semi')
          .groupBy(F.to_date('date_commande').alias('jour'))
          .agg(F.sum('montant').alias('chiffre_affaires'), F.count('*').alias('commandes_payees')))
ecrire(ventes, 'gold', 'ventes_journalieres')
ecrire(commandes.groupBy(F.to_date('date_commande').alias('jour')).agg(F.count('*').alias('nombre_commandes')), 'gold', 'commandes_journalieres')
ecrire(interactions.groupBy('product_id', 'categorie').agg(F.count('*').alias('nombre_interactions')), 'gold', 'popularite_produits')
print('PIPELINE_TERMINE', flush=True)
spark.stop()
