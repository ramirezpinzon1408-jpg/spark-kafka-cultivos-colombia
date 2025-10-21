from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, FloatType, IntegerType

# --- Crear sesión de Spark ---
spark = SparkSession.builder \
    .appName("KafkaStreamCultivos") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --- Esquema del dataset ---
schema = StructType() \
    .add("a_o", StringType()) \
    .add("departamento", StringType()) \
    .add("cultivo", StringType()) \
    .add("rendimiento_t_ha", StringType())

# --- Leer desde Kafka ---
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "cultivos_data") \
    .option("startingOffsets", "earliest") \
    .load()

# --- Convertir el valor (bytes) a JSON ---
df_parsed = df_kafka.selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*")

# --- Mostrar en consola ---
query = df_parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
