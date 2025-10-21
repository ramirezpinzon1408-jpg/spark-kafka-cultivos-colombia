# 🌾 Análisis de Rendimiento de Cultivos en Colombia con Spark y Kafka

## 📘 Descripción

Este proyecto implementa un flujo de **procesamiento batch y streaming** utilizando **Apache Spark** y **Apache Kafka**.  
El objetivo es analizar el **rendimiento de cultivos agrícolas en Colombia** a partir de datos abiertos del portal [datos.gov.co](https://www.datos.gov.co/resource/2pnw-mmge.json).

El sistema realiza dos tareas principales:
- Procesamiento **batch** para descargar, limpiar y transformar los datos.
- Procesamiento **en tiempo real** para consumir y analizar los registros desde Kafka usando **Spark Structured Streaming**.

---

## ⚙️ Componentes del Proyecto

### 1️⃣ Procesamiento Batch (`kafka_producer_api_cultivos.py`)
- Descarga los datos desde la API pública.
- Limpia y transforma la información.
- Envía los registros procesados al tópico Kafka **`cultivos_data`**.

### 2️⃣ Procesamiento Streaming (`spark_stream_cultivos.py`)
- Consume los datos del tópico **Kafka**.
- Procesa los mensajes en tiempo real usando **Spark Structured Streaming**.
- Muestra los resultados en consola.

---

## 🧰 Tecnologías Utilizadas

| Tecnología | Descripción |
|-------------|-------------|
| **Apache Spark 3.5.6** | Procesamiento distribuido batch y streaming |
| **Apache Kafka** | Plataforma de mensajería para transmisión en tiempo real |
| **Python 3.10** | Lenguaje de programación principal |
| **PySpark** | API de Python para trabajar con Spark |
| **Pandas** | Limpieza y manipulación de datos |
| **JSON API** | Fuente de datos públicos de Colombia |

---

## 🚀 Ejecución del Proyecto

### 🔹 1️⃣ Iniciar Zookeeper y Kafka

```bash
/opt/kafka/bin/zookeeper-server-start.sh -daemon /opt/kafka/config/zookeeper.properties
/opt/kafka/bin/kafka-server-start.sh -daemon /opt/kafka/config/server.properties

## 👨‍💻 Autor
**LUIS FELIPE RAMIREZ PINZON**  
Proyecto de práctica de *Procesamiento de Big Data con Spark y Kafka*.
# spark-kafka-cultivos-colombia
