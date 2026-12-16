from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName('test-delta')
         .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
spark.createDataFrame([(1,)], ['valeur']).write.format('delta').mode('overwrite').save('/tmp/test-delta')
print('TEST_DELTA:', spark.read.format('delta').load('/tmp/test-delta').count())
spark.stop()
