# 🚜 Análisis de Rendimiento de Cultivos en Colombia con Spark y Kafka

## 📄 Descripción
Este proyecto implementa un flujo de **procesamiento batch y streaming** usando **Apache Spark** y **Apache Kafka**.  
Se utiliza el conjunto de datos público de [datos.gov.co](https://www.datos.gov.co/resource/2pnw-mmge.json), que contiene información sobre el **rendimiento de cultivos agrícolas en Colombia**.

## ⚙️ Componentes del Proyecto
### 1. Procesamiento Batch (`kafka_producer_api_cultivos.py`)
- Descarga los datos desde la API pública.
- Limpia y transforma la información.
- Envía los registros al tópico Kafka `cultivos_data`.

### 2. Procesamiento Streaming (`spark_stream_cultivos.py`)
- Consume los datos del tópico Kafka.
- Procesa los mensajes en tiempo real usando **Spark Structured Streaming**.
- Muestra resultados en consola.

## 🧰 Tecnologías Utilizadas
- Apache Spark 3.5.6  
- Apache Kafka  
- Python 3.10  
- PySpark  
- Pandas  
- JSON API (Datos Abiertos de Colombia)

## 🚀 Ejecución

### Iniciar Zookeeper y Kafka:
```bash
/opt/Kafka/bin/zookeeper-server-start.sh -daemon /opt/Kafka/config/zookeeper.properties
/opt/Kafka/bin/kafka-server-start.sh -daemon /opt/Kafka/config/server.properties
## 👨‍💻 Autor
**LUIS FELIPE RAMIREZ PINZON**  
Proyecto de práctica de *Procesamiento de Big Data con Spark y Kafka*.
# spark-kafka-cultivos-colombia
