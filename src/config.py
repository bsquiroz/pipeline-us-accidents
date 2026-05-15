"""
============================================================
Configuración global del Pipeline de Detección de Riesgo Vial
============================================================
Centraliza puertos, nombres de topics, conexiones y rutas.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# ============================================================
# RUTAS DEL PROYECTO
# ============================================================
BASE_DIR = Path(__file__).resolve().parent.parent  # raíz del proyecto
DATA_DIR = BASE_DIR / "data"
CSV_PATH = DATA_DIR / "US_Accidents_March23.csv"

# ============================================================
# KAFKA
# ============================================================
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "accidents-stream")

# Configuración del producer
KAFKA_PRODUCER_CONFIG = {
    "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",              # Espera confirmación de todos los brokers
    "retries": 3,               # Reintentos en caso de fallo
    "linger_ms": 10,            # Espera 10ms para agrupar mensajes
    "compression_type": "gzip", # Comprime para enviar menos bytes
}

# ============================================================
# MONGODB
# ============================================================
MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:admin123@localhost:27017/")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "traffic_pipeline")

# Colecciones
MONGO_COLLECTION_RAW = "raw_accidents"          # Todos los accidentes
MONGO_COLLECTION_ALERTS = "alerts"              # Solo alertas (risk_score >= 60)
MONGO_COLLECTION_STATS = "stats"                # Estadísticas agregadas

# ============================================================
# PRODUCER — Velocidad y comportamiento
# ============================================================
# Cuántos eventos por segundo enviar (configurable)
PRODUCER_RATE_PER_SECOND = 2000     # Empezar con 200/seg -> 2000/seg max (ajustar según capacidad)
PRODUCER_BATCH_SIZE = 1000            # Imprimir progreso cada N envíos -> 1000 max para no saturar la consola
PRODUCER_MAX_RECORDS = None         # None = enviar todo el dataset
                                    # o pon un número (ej. 100_000) para pruebas

# ============================================================
# COLUMNAS DEL DATASET QUE USAREMOS
# ============================================================
COLUMNAS_PIPELINE = [
    "ID",
    "Severity",
    "Start_Time",
    "Start_Lat",
    "Start_Lng",
    "City",
    "State",
    "Temperature(F)",
    "Visibility(mi)",
    "Weather_Condition",
    "Wind_Speed(mph)",
    "Precipitation(in)",
]

# ============================================================
# RISK SCORE — Umbrales de alerta
# ============================================================
RISK_THRESHOLD_HIGH = 60     # >= 60 → ALERTA ALTA
RISK_THRESHOLD_MEDIUM = 30   # 30-59 → ALERTA MEDIA
                             # < 30  → RIESGO BAJO
