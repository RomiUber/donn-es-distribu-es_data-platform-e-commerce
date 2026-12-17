"""Kafka -> Bronze -> Silver et fenêtres Gold, avec checkpoints distincts."""
import json
import os
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

base = os.environ.get('STREAMING_BASE', '/projet/donnees_streaming')
broker = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:19092')
prefixe_topics = os.environ.get('KAFKA_TOPIC_PREFIX', '')
retard = os.environ.get('STREAM_WATERMARK', '2 minutes')
spark = (SparkSession.builder.appName('ecommerce-streaming')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.shuffle.partitions', '4')
         .getOrCreate())
spark.sparkContext.setLogLevel('WARN')
Path(base, 'metrics').mkdir(parents=True, exist_ok=True)


def location(couche, nom):
    return f'{base}/{couche}/{nom}'


def sink(df, nom, couche, output='append'):
    return (df.writeStream.format('delta').outputMode(output).queryName(nom)
            .option('checkpointLocation', location('checkpoints', nom))
            .trigger(processingTime='10 seconds').start(location(couche, nom)))


def kafka(topics):
    return (spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', broker)
            .option('subscribe', ','.join(prefixe_topics + t for t in topics.split(',')))
            .option('startingOffsets', 'earliest')
            .option('failOnDataLoss', 'true').load())


def prepare_table(path, schema):
    if not os.path.exists(f'{path}/_delta_log'):
        spark.createDataFrame([], schema).write.format('delta').mode('errorifexists').save(path)


click_schema = T.StructType([
    T.StructField('event_id', T.StringType()), T.StructField('user_id', T.StringType()),
    T.StructField('product_id', T.StringType()), T.StructField('session_id', T.StringType()),
    T.StructField('event_type', T.StringType()), T.StructField('event_ts', T.TimestampType()),
    T.StructField('ts_envoi', T.TimestampType()),
])
payment_schema = T.StructType([
    T.StructField('payment_id', T.StringType()), T.StructField('order_id', T.StringType()),
    T.StructField('montant', T.DecimalType(12, 2)), T.StructField('statut', T.StringType()),
    T.StructField('event_ts', T.TimestampType()), T.StructField('ts_envoi', T.TimestampType()),
])
prepare_table(location('silver', 'clics_valides'), click_schema)
prepare_table(location('silver', 'paiements_valides'), payment_schema)

brut = kafka('clicks,orders,payments').select(
    'topic', 'partition', 'offset', F.col('timestamp').alias('kafka_timestamp'),
    F.col('key').cast('string').alias('cle'), F.col('value').cast('string').alias('valeur_json'),
    F.current_timestamp().alias('ingestion_ts'))
queries = [sink(brut, 'archive_kafka', 'bronze')]


def parsed(topic, schema):
    return (kafka(topic).select(F.from_json(F.col('value').cast('string'), schema).alias('v'))
            .select('v.*'))


clicks = parsed('clicks', click_schema).filter(
    F.col('event_id').isNotNull() & F.col('user_id').isNotNull() & F.col('product_id').isNotNull()
    & F.col('session_id').isNotNull() & F.col('event_ts').isNotNull() & F.col('ts_envoi').isNotNull()
    & F.col('event_type').isin('view', 'add_to_cart', 'purchase'))
clicks = clicks.withWatermark('event_ts', retard).dropDuplicatesWithinWatermark(['event_id'])
queries.append(sink(clicks, 'clics_valides', 'silver'))

payments = parsed('payments', payment_schema).filter(
    F.col('payment_id').isNotNull() & F.col('order_id').isNotNull() & (F.col('montant') >= 0)
    & F.col('event_ts').isNotNull() & F.col('ts_envoi').isNotNull()
    & F.col('statut').isin('valide', 'echoue'))
payments = payments.withWatermark('event_ts', retard).dropDuplicatesWithinWatermark(['payment_id'])
queries.append(sink(payments, 'paiements_valides', 'silver'))

clics_flux = spark.readStream.format('delta').load(location('silver', 'clics_valides'))
clics_fenetres = (clics_flux.withWatermark('event_ts', retard)
                 .groupBy(F.window('event_ts', '1 minute'), 'product_id')
                 .agg(F.count('*').alias('nombre_clics'), F.max('ts_envoi').alias('dernier_envoi'))
                 .select(F.col('window.start').alias('debut_fenetre'), F.col('window.end').alias('fin_fenetre'),
                         'product_id', 'nombre_clics', 'dernier_envoi')
                 .withColumn('calcul_ts', F.current_timestamp()))
queries.append(sink(clics_fenetres, 'clics_par_produit_1min', 'gold'))

paiements_flux = spark.readStream.format('delta').load(location('silver', 'paiements_valides'))
paiements_fenetres = (paiements_flux.filter(F.col('statut') == 'valide').withWatermark('event_ts', retard)
                     .groupBy(F.window('event_ts', '5 minutes'))
                     .agg(F.sum('montant').alias('montant_paiements'), F.count('*').alias('nombre_paiements'),
                          F.max('ts_envoi').alias('dernier_envoi'))
                     .select(F.col('window.start').alias('debut_fenetre'), F.col('window.end').alias('fin_fenetre'),
                             'montant_paiements', 'nombre_paiements', 'dernier_envoi')
                     .withColumn('calcul_ts', F.current_timestamp()))
queries.append(sink(paiements_fenetres, 'paiements_5min', 'gold'))

print('STREAMING_DEMARRE: ' + ', '.join(q.name for q in queries), flush=True)
seen = set()
try:
    while True:
        for q in queries:
            if q.exception():
                raise RuntimeError(f'{q.name}: {q.exception()}')
            for progress in q.recentProgress:
                # Un même batchId peut apparaître dans plusieurs rapports sans données.
                key = (q.name, progress['runId'], progress['batchId'], progress['timestamp'])
                if key not in seen:
                    with open(f'{base}/metrics/progress.jsonl', 'a', encoding='utf-8') as f:
                        f.write(json.dumps({'query_name': q.name, **progress}, ensure_ascii=False) + '\n')
                    seen.add(key)
        time.sleep(5)
except KeyboardInterrupt:
    pass
finally:
    for q in queries:
        q.stop()
    spark.stop()
