"""
============================================================
Producer de Kafka — US Accidents Streaming
============================================================
Lee el CSV de accidentes y envía cada fila como evento JSON
al topic de Kafka, simulando un flujo en tiempo real.
"""

import sys
import time
import signal
from datetime import datetime

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

from config import (
    CSV_PATH,
    KAFKA_TOPIC,
    KAFKA_PRODUCER_CONFIG,
    PRODUCER_RATE_PER_SECOND,
    PRODUCER_BATCH_SIZE,
    PRODUCER_MAX_RECORDS,
    COLUMNAS_PIPELINE,
)
from utils import fila_a_dict, serializar_json, imprimir_progreso


# ============================================================
# Variables globales para manejo de interrupciones
# ============================================================
detener = False


def manejar_interrupcion(sig, frame):
    global detener
    print("\n\nInterrupción detectada. Cerrando producer...")
    detener = True


# ============================================================
# Crear el productor
# ============================================================
def crear_productor():
    """Inicializa el KafkaProducer con la configuración."""
    print("Conectando a Kafka...")
    try:
        producer = KafkaProducer(
            value_serializer=serializar_json,
            **KAFKA_PRODUCER_CONFIG,
        )
        print(f"Conectado a Kafka en {KAFKA_PRODUCER_CONFIG['bootstrap_servers']}")
        return producer
    except KafkaError as e:
        print(f"Error conectando a Kafka: {e}")
        sys.exit(1)


# ============================================================
# Función principal
# ============================================================
def main():
    global detener
    signal.signal(signal.SIGINT, manejar_interrupcion)

    print("=" * 60)
    print("PRODUCER — US Accidents → Kafka")
    print("=" * 60)
    print(f"CSV: {CSV_PATH}")
    print(f"Topic: {KAFKA_TOPIC}")
    print(f"Velocidad: {PRODUCER_RATE_PER_SECOND} eventos/segundo")
    print(f"Máximo registros: {PRODUCER_MAX_RECORDS or 'TODOS'}")
    print("=" * 60)

    # Verificar que el CSV existe
    if not CSV_PATH.exists():
        print(f"Archivo no encontrado: {CSV_PATH}")
        sys.exit(1)

    # Crear productor
    producer = crear_productor()

    # ============================================================
    # Contar filas totales (para barra de progreso)
    # ============================================================
    print("\nContando filas del CSV (puede tardar 30-60s)...")
    total_filas = sum(1 for _ in open(CSV_PATH, encoding="utf-8")) - 1  # -1 por header
    if PRODUCER_MAX_RECORDS:
        total_filas = min(total_filas, PRODUCER_MAX_RECORDS)
    print(f"Total a procesar: {total_filas:,} filas\n")

    # ============================================================
    # Calcular pausa entre envíos
    # ============================================================
    pausa_entre_eventos = 1.0 / PRODUCER_RATE_PER_SECOND

    # ============================================================
    # Leer CSV por chunks (no carga todo en RAM)
    # ============================================================
    enviados = 0
    errores = 0
    inicio = datetime.now()

    print("Iniciando envío de eventos...\n")

    try:
        for chunk in pd.read_csv(
            CSV_PATH,
            chunksize=5_000,
            usecols=COLUMNAS_PIPELINE,
            parse_dates=["Start_Time"],
            low_memory=False,
        ):
            if detener:
                break

            for _, fila in chunk.iterrows():
                if detener:
                    break

                if PRODUCER_MAX_RECORDS and enviados >= PRODUCER_MAX_RECORDS:
                    detener = True
                    break

                # Convertir fila a diccionario JSON-safe
                evento = fila_a_dict(fila)

                # Enviar a Kafka
                try:
                    producer.send(KAFKA_TOPIC, value=evento)
                    enviados += 1
                except KafkaError as e:
                    errores += 1
                    if errores < 5:
                        print(f"\nError enviando: {e}")

                # Progreso
                if enviados % PRODUCER_BATCH_SIZE == 0:
                    imprimir_progreso(enviados, total_filas, inicio)

                # Throttle (controlar velocidad)
                time.sleep(pausa_entre_eventos)

    finally:
        # ============================================================
        # Cierre limpio
        # ============================================================
        print("\n\nEsperando confirmación de mensajes pendientes...")
        producer.flush(timeout=30)
        producer.close()

        # ============================================================
        # Resumen final
        # ============================================================
        duracion = (datetime.now() - inicio).total_seconds()
        print("\n" + "=" * 60)
        print("RESUMEN FINAL")
        print("=" * 60)
        print(f"Eventos enviados : {enviados:,}")
        print(f"Errores          : {errores:,}")
        print(f"⏱Duración total   : {duracion:.1f} segundos")
        if duracion > 0:
            print(f"⚡ Velocidad real   : {enviados / duracion:.0f} eventos/s")
        print("=" * 60)


if __name__ == "__main__":
    main()
