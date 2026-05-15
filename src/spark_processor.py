"""
============================================================
Spark Structured Streaming — Procesador de Accidentes
============================================================
Lee eventos en streaming desde Kafka, calcula risk_score,
clasifica alertas y guarda en MongoDB.
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, when, lit, current_timestamp,
    hour, lower, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType
)

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    MONGO_URI,
    MONGO_DATABASE,
    MONGO_COLLECTION_RAW,
    MONGO_COLLECTION_ALERTS,
    RISK_THRESHOLD_HIGH,
    RISK_THRESHOLD_MEDIUM,
)


# ============================================================
# Esquema del JSON que viene de Kafka
# ============================================================
# IMPORTANTE: el esquema debe coincidir EXACTO con lo que envía el producer
SCHEMA_ACCIDENTE = StructType([
    StructField("ID", StringType(), True),
    StructField("Severity", IntegerType(), True),
    StructField("Start_Time", StringType(), True),  # llega como ISO string
    StructField("Start_Lat", DoubleType(), True),
    StructField("Start_Lng", DoubleType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Temperature(F)", DoubleType(), True),
    StructField("Visibility(mi)", DoubleType(), True),
    StructField("Weather_Condition", StringType(), True),
    StructField("Wind_Speed(mph)", DoubleType(), True),
    StructField("Precipitation(in)", DoubleType(), True),
])


# ============================================================
# Crear sesión de Spark con conectores Kafka + MongoDB
# ============================================================
def crear_spark_session():
    """
    Crea SparkSession con los paquetes necesarios:
    - spark-sql-kafka: para leer de Kafka
    - mongo-spark-connector: para escribir en MongoDB
    """
    print("Iniciando SparkSession...")

    spark = (
        SparkSession.builder
        .appName("TrafficRiskPipeline")
        # Conectores Maven (Spark los descarga automáticamente)
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"
        )
        # MongoDB connection
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.database", MONGO_DATABASE)
        # Configuración de rendimiento
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint")
        .config("spark.sql.shuffle.partitions", "4")  # 4 particiones (suficiente local)
        # Reducir verbosidad de logs
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    # Reducir nivel de log a WARN (menos ruido)
    spark.sparkContext.setLogLevel("WARN")

    print(f"Spark {spark.version} listo")
    return spark


# ============================================================
# Lógica de cálculo del risk_score
# ============================================================
def calcular_risk_score(df):
    """
    Aplica las reglas de scoring usando funciones de Spark (sin UDF, más rápido).

    Reglas:
    + 50 si Severity == 4
    + 30 si Severity == 3
    + 10 si Severity == 2
    + 20 si clima severo (snow, storm, heavy, thunder)
    + 10 si clima adverso (rain, fog, mist, drizzle)
    + 15 si visibilidad < 1 milla
    +  8 si visibilidad < 5 millas
    + 10 si viento > 20 mph
    + 10 si hora entre 22-6 (madrugada)
    """
    df = df.withColumn(
        "score_severidad",
        when(col("Severity") == 4, 50)
        .when(col("Severity") == 3, 30)
        .when(col("Severity") == 2, 10)
        .otherwise(0)
    )

    weather_lower = lower(col("Weather_Condition"))
    df = df.withColumn(
        "score_clima",
        when(
            weather_lower.rlike("snow|storm|heavy|thunder"),
            20
        ).when(
            weather_lower.rlike("rain|fog|mist|drizzle"),
            10
        ).otherwise(0)
    )

    df = df.withColumn(
        "score_visibilidad",
        when(col("Visibility(mi)") < 1, 15)
        .when(col("Visibility(mi)") < 5, 8)
        .otherwise(0)
    )

    df = df.withColumn(
        "score_viento",
        when(col("Wind_Speed(mph)") > 20, 10).otherwise(0)
    )

    df = df.withColumn(
        "hora_dia",
        hour(col("Start_Time_TS"))
    )
    df = df.withColumn(
        "score_hora",
        when((col("hora_dia") >= 22) | (col("hora_dia") <= 6), 10).otherwise(0)
    )

    # Score final (sumamos todos)
    df = df.withColumn(
        "risk_score",
        col("score_severidad")
        + col("score_clima")
        + col("score_visibilidad")
        + col("score_viento")
        + col("score_hora")
    )

    # Clasificación de alerta
    df = df.withColumn(
        "nivel_alerta",
        when(col("risk_score") >= RISK_THRESHOLD_HIGH, "ALTA")
        .when(col("risk_score") >= RISK_THRESHOLD_MEDIUM, "MEDIA")
        .otherwise("BAJA")
    )

    return df


# ============================================================
# Escritura a MongoDB (un batch a la vez)
# ============================================================
def escribir_a_mongo(batch_df, batch_id):
    """
    Función que se ejecuta por cada micro-batch de streaming.
    Escribe:
    - TODOS los accidentes en raw_accidents
    - SOLO alertas ALTAS en alerts
    """
    count = batch_df.count()
    if count == 0:
        return

    # 1. Guardar todos en raw_accidents
    (
        batch_df.write
        .format("mongodb")
        .mode("append")
        .option("database", MONGO_DATABASE)
        .option("collection", MONGO_COLLECTION_RAW)
        .save()
    )

    # 2. Guardar solo alertas ALTAS
    alertas = batch_df.filter(col("nivel_alerta") == "ALTA")
    alertas_count = alertas.count()

    if alertas_count > 0:
        (
            alertas.write
            .format("mongodb")
            .mode("append")
            .option("database", MONGO_DATABASE)
            .option("collection", MONGO_COLLECTION_ALERTS)
            .save()
        )

    # Log del batch
    print(
        f"📦 Batch {batch_id:>4} | "
        f"Procesados: {count:>5} | "
        f"🚨 Alertas ALTAS: {alertas_count:>3}"
    )


# ============================================================
# Función principal
# ============================================================
def main():
    print("=" * 60)
    print("SPARK STRUCTURED STREAMING — Traffic Risk Pipeline")
    print("=" * 60)
    print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {KAFKA_TOPIC}")
    print(f"MongoDB: {MONGO_DATABASE}")
    print("=" * 60)

    spark = crear_spark_session()

    # ============================================================
    # 1. Leer de Kafka como stream
    # ============================================================
    print("\nConfigurando lectura desde Kafka...")
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")  # leer desde el principio
        .option("failOnDataLoss", "false")
        .load()
    )

    # ============================================================
    # 2. Parsear el JSON
    # ============================================================
    # El value de Kafka es binario → casteamos a string y parseamos JSON
    df_parsed = (
        df_kafka
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), SCHEMA_ACCIDENTE).alias("data"))
        .select("data.*")
    )

    # ============================================================
    # 3. Convertir Start_Time string a timestamp
    # ============================================================
    df_parsed = df_parsed.withColumn(
        "Start_Time_TS",
        col("Start_Time").cast(TimestampType())
    )

    # ============================================================
    # 4. Calcular risk_score y nivel_alerta
    # ============================================================
    df_scored = calcular_risk_score(df_parsed)

    # Agregar timestamp de procesamiento
    df_scored = df_scored.withColumn("processed_at", current_timestamp())

    # ============================================================
    # 5. Escribir el stream a MongoDB usando foreachBatch
    # ============================================================
    print("Pipeline configurado. Iniciando streaming...\n")
    print("─" * 60)

    query = (
        df_scored.writeStream
        .foreachBatch(escribir_a_mongo)
        .outputMode("append")
        .trigger(processingTime="5 seconds")  # procesa cada 5 seg
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n\nInterrupción detectada. Deteniendo Spark...")
        query.stop()
        spark.stop()
        print("Spark cerrado limpiamente")


if __name__ == "__main__":
    main()
