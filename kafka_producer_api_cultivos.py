#!/usr/bin/env python3
import os
import json
import time
import requests
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer
from pyspark.sql import SparkSession

# ---------------------------
# 🔧 CONFIGURACIÓN GENERAL
# ---------------------------
API_URL = "https://www.datos.gov.co/resource/2pnw-mmge.json"
TOPIC = "cultivos_data"
OUTPUT_DIR = f"./output/cultivos_batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
os.makedirs(OUTPUT_DIR, exist_ok=True)

print(f"📂 OUTPUT_DIR = {OUTPUT_DIR}")
print(f"🌐 Descargando datos desde: {API_URL}")

# ---------------------------
# 📥 DESCARGA DEL DATASET
# ---------------------------
try:
    response = requests.get(API_URL)
    response.raise_for_status()
    data = response.json()
    print(f"✅ Descarga completada correctamente. Total registros: {len(data)}")
except Exception as e:
    print(f"❌ Error al descargar los datos: {e}")
    exit(1)

# ---------------------------
# 🚀 INICIAR SPARK
# ---------------------------
spark = SparkSession.builder.appName("CultivosKafkaProducer").getOrCreate()
print("🚀 Spark iniciado correctamente.")

# ---------------------------
# 🧹 CREAR DATAFRAME
# ---------------------------
try:
    print("📥 Cargando datos desde JSON plano...")
    df_pd = pd.DataFrame(data)
    df = spark.createDataFrame(df_pd)
    print("✅ DataFrame creado correctamente desde pandas.")
    df.printSchema()
    df.show(5, truncate=False)
except Exception as e:
    print(f"❌ Error al crear DataFrame: {e}")
    spark.stop()
    exit(1)

# ---------------------------
# 📤 ENVIAR A KAFKA
# ---------------------------
try:
    print(f"🚚 Enviando datos al tópico Kafka '{TOPIC}'...")
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
    )

    enviados = 0
    for _, row in df_pd.iterrows():
        mensaje = row.to_dict()
        producer.send(TOPIC, value=mensaje)
        enviados += 1
        if enviados % 100 == 0:
            print(f"   → {enviados} registros enviados...")

    producer.flush()
    producer.close()
    print(f"✅ Envío completo. Total registros enviados: {enviados}")
except Exception as e:
    print(f"❌ Error al enviar datos a Kafka: {e}")

# ---------------------------
# 📴 CIERRE
# ---------------------------
spark.stop()
print("🧹 Spark finalizado correctamente.")
