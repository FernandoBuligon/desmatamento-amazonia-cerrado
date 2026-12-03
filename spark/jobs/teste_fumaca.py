"""Teste de fumaça do cluster: grava e lê no HDFS com executores no YARN."""
import socket
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("teste_fumaca").getOrCreate()
sc = spark.sparkContext
df = spark.range(10_000_000).withColumn("grupo", F.col("id") % 10)
df.write.mode("overwrite").parquet("hdfs://namenode:8020/tmp/teste_fumaca")
lido = spark.read.parquet("hdfs://namenode:8020/tmp/teste_fumaca")
print("linhas:", lido.count())
print("grupos:", lido.groupBy("grupo").count().orderBy("grupo").collect()[:3])
hosts = sc.parallelize(range(64), 16).map(lambda _: socket.gethostname()).distinct().collect()
print("executores em:", sorted(hosts))
print("spark:", spark.version, "| master:", sc.master, "| app:", sc.applicationId)
spark.stop()
