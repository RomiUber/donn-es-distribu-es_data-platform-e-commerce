"""Bronze Delta -> controles durables, rejets et rapprochement commandes/paiements."""
import os
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F, types as T

BASE = os.environ.get('ETAPE11_BASE', '/projet/donnees_streaming_etape11')
BRONZE = os.environ.get('ETAPE11_BRONZE', '/projet/donnees_streaming/bronze/archive_kafka')
spark = (SparkSession.builder.appName('ecommerce-etape11')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.databricks.delta.snapshotPartitions', '2')
         .config('spark.sql.shuffle.partitions', '4').getOrCreate())
spark.sparkContext.setLogLevel('WARN')

schema = T.StructType([
    T.StructField('event_id', T.StringType()), T.StructField('order_id', T.StringType()),
    T.StructField('payment_id', T.StringType()), T.StructField('user_id', T.StringType()),
    T.StructField('product_id', T.StringType()), T.StructField('session_id', T.StringType()),
    T.StructField('event_type', T.StringType()), T.StructField('quantite', T.IntegerType()),
    T.StructField('montant', T.DecimalType(12, 2)), T.StructField('statut', T.StringType()),
    T.StructField('event_ts', T.TimestampType()), T.StructField('ts_envoi', T.TimestampType())])


def path(name):
    return f'{BASE}/{name}'


def merge_insert(df, name, condition):
    """Insertion idempotente ; les lignes existantes ne sont jamais remplacees."""
    dest = path(name)
    if not DeltaTable.isDeltaTable(spark, dest):
        df.limit(0).write.format('delta').mode('overwrite').save(dest)
    (DeltaTable.forPath(spark, dest).alias('d').merge(df.alias('s'), condition)
     .whenNotMatchedInsertAll().execute())


def nonvide(col):
    return col.isNotNull() & (F.length(F.trim(col)) > 0)


def process_batch(bronze, batch_id):
    print(f'ETAPE11_BATCH_DEBUT {batch_id}', flush=True)
    parsed = (bronze.filter(F.col('topic').isin('clicks', 'orders', 'payments'))
              .withColumn('payload', F.from_json('valeur_json', schema))
              .select('*', 'payload.*').drop('payload'))
    clients = spark.read.option('header', True).csv('/projet/donnees_brutes/clients.csv').select(
        F.col('user_id').alias('client_reference'))
    produits = spark.read.option('header', True).csv('/projet/donnees_brutes/produits.csv').select(
        F.col('product_id').alias('produit_reference'))
    parsed = (parsed.join(F.broadcast(clients), parsed.user_id == clients.client_reference, 'left')
              .join(F.broadcast(produits), parsed.product_id == produits.produit_reference, 'left'))
    commun = (nonvide(F.col('valeur_json')) & F.col('event_ts').isNotNull()
              & F.col('ts_envoi').isNotNull()
              & (F.col('event_ts') <= F.expr('kafka_timestamp + INTERVAL 5 MINUTES')))
    clic = (nonvide(F.col('event_id')) & nonvide(F.col('user_id')) & nonvide(F.col('product_id'))
            & nonvide(F.col('session_id')) & F.col('event_type').isin('view', 'add_to_cart', 'purchase')
            & F.col('client_reference').isNotNull() & F.col('produit_reference').isNotNull()
            & (F.col('cle') == F.col('user_id')))
    commande = (nonvide(F.col('order_id')) & nonvide(F.col('user_id')) & nonvide(F.col('product_id'))
                & (F.col('quantite') > 0) & (F.col('montant') >= 0) & (F.col('statut') == 'creee')
                & F.col('client_reference').isNotNull() & F.col('produit_reference').isNotNull()
                & (F.col('cle') == F.col('order_id')))
    paiement = (nonvide(F.col('payment_id')) & nonvide(F.col('order_id'))
                & (F.col('montant') >= 0) & F.col('statut').isin('valide', 'echoue')
                & (F.col('cle') == F.col('order_id')))
    validite = commun & (F.when(F.col('topic') == 'clicks', clic)
                         .when(F.col('topic') == 'orders', commande).otherwise(paiement))
    parsed = parsed.withColumn('valide', F.coalesce(validite, F.lit(False))).cache()
    invalides = (parsed.filter(~F.col('valide'))
                 .select('topic', 'partition', 'offset', 'kafka_timestamp', 'cle', 'valeur_json')
                 .withColumn('motif', F.lit('donnees_invalides_ou_reference_inconnue')))
    merge_insert(invalides, 'rejets/evenements',
                 'd.topic = s.topic AND d.partition = s.partition AND d.offset = s.offset')

    for topic, identifiant, table in [('clicks', 'event_id', 'clics'),
                                      ('orders', 'order_id', 'commandes'),
                                      ('payments', 'payment_id', 'paiements')]:
        lignes = parsed.filter(F.col('valide') & (F.col('topic') == topic)).drop(
            'valide', 'client_reference', 'produit_reference')
        dest = path('silver/' + table)
        if not DeltaTable.isDeltaTable(spark, dest):
            lignes.limit(0).write.format('delta').mode('overwrite').save(dest)
        precedents = spark.read.format('delta').load(dest).select(
            F.col(identifiant).alias('id_existant'), F.col('partition').alias('partition_existante'),
            F.col('offset').alias('offset_existant'), F.col('valeur_json').alias('json_existant'))
        candidats = lignes.join(precedents, lignes[identifiant] == precedents.id_existant, 'left')
        fenetre = Window.partitionBy(identifiant).orderBy('kafka_timestamp', 'partition', 'offset')
        candidats = candidats.withColumn('rang', F.row_number().over(fenetre))
        # La relecture du meme offset apres panne n'est pas un doublon metier.
        meme_offset = ((F.col('partition') == F.col('partition_existante'))
                       & (F.col('offset') == F.col('offset_existant')))
        doubles = candidats.filter((F.col('id_existant').isNotNull() & ~meme_offset)
                                   | (F.col('id_existant').isNull() & (F.col('rang') > 1)))
        doubles = (doubles.select('topic', 'partition', 'offset', 'kafka_timestamp', 'cle', 'valeur_json')
                   .withColumn('motif', F.lit('identifiant_deja_recu_a_examiner')))
        merge_insert(doubles, 'rejets/evenements',
                     'd.topic = s.topic AND d.partition = s.partition AND d.offset = s.offset')
        nouveaux = (candidats.filter(F.col('id_existant').isNull() & (F.col('rang') == 1))
                    .drop('id_existant', 'partition_existante', 'offset_existant', 'json_existant', 'rang'))
        merge_insert(nouveaux, 'silver/' + table, f'd.{identifiant} = s.{identifiant}')

    commandes = spark.read.format('delta').load(path('silver/commandes')).alias('c')
    paiements = spark.read.format('delta').load(path('silver/paiements')).alias('p')
    rapprochement = (commandes.join(paiements, F.col('c.order_id') == F.col('p.order_id'), 'full')
        .select(F.coalesce(F.col('c.order_id'), F.col('p.order_id')).alias('order_id'),
                F.col('c.user_id'), F.col('c.product_id'), F.col('c.quantite'),
                F.col('c.montant').alias('montant_commande'), F.col('c.event_ts').alias('date_commande'),
                F.col('p.payment_id'), F.col('p.montant').alias('montant_paiement'),
                F.col('p.statut').alias('statut_paiement'), F.col('p.event_ts').alias('date_paiement'))
        .withColumn('etat', F.when(F.col('date_commande').isNull(), 'paiement_sans_commande')
                    .when(F.col('payment_id').isNull(), 'commande_en_attente')
                    .when(F.col('montant_commande') != F.col('montant_paiement'), 'montant_incoherent')
                    .when(F.col('statut_paiement') == 'echoue', 'paiement_echoue')
                    .otherwise('paiement_valide')))
    rapprochement.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(
        path('silver/rapprochement_commandes_paiements'))
    parsed.unpersist()
    print(f'ETAPE11_BATCH_TERMINE {batch_id}', flush=True)


if not os.path.exists(BRONZE + '/_delta_log'):
    raise SystemExit('Bronze absent : demarrer le service spark de l’etape 9 avant l’etape 11.')
source = spark.readStream.format('delta').load(BRONZE)
query = (source.writeStream.foreachBatch(process_batch).outputMode('append')
         .option('checkpointLocation', path('checkpoint'))
         .trigger(processingTime='30 seconds').start())
print('ETAPE11_DEMARREE', flush=True)
query.awaitTermination()
