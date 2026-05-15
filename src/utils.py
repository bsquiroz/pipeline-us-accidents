"""
============================================================
Funciones auxiliares del pipeline
============================================================
Limpieza, conversión y serialización de datos.
"""

import math
import json
from datetime import datetime


def limpiar_valor(valor):
    """
    Convierte NaN, NaT y valores no serializables a None.
    Kafka necesita JSON limpio.
    """
    if valor is None:
        return None
    # NaN de float
    if isinstance(valor, float) and math.isnan(valor):
        return None
    # NaT de pandas (timestamps nulos)
    if str(valor) in ("NaT", "nan", "NaN", ""):
        return None
    return valor


def fila_a_dict(fila):
    """
    Convierte una fila de pandas (Series) a un diccionario serializable a JSON.
    Limpia NaN, convierte timestamps a strings ISO.
    """
    resultado = {}
    for col, val in fila.items():
        val_limpio = limpiar_valor(val)
        # Timestamps → string ISO
        if hasattr(val_limpio, "isoformat"):
            val_limpio = val_limpio.isoformat()
        resultado[col] = val_limpio
    return resultado


def serializar_json(obj):
    """
    Convierte un diccionario a bytes JSON para enviar a Kafka.
    """
    return json.dumps(obj, default=str).encode("utf-8")


def formatear_tiempo_transcurrido(segundos):
    """
    Formatea segundos a 'Xh Ym Zs' legible.
    """
    horas = int(segundos // 3600)
    minutos = int((segundos % 3600) // 60)
    segs = int(segundos % 60)
    partes = []
    if horas > 0:
        partes.append(f"{horas}h")
    if minutos > 0 or horas > 0:
        partes.append(f"{minutos}m")
    partes.append(f"{segs}s")
    return " ".join(partes)


def imprimir_progreso(actual, total, inicio_ts):
    """
    Imprime una barra de progreso simple con estadísticas.
    """
    elapsed = (datetime.now() - inicio_ts).total_seconds()
    rate = actual / elapsed if elapsed > 0 else 0
    pct = (actual / total * 100) if total else 0
    eta_seg = (total - actual) / rate if rate > 0 and total else 0

    barra_len = 30
    llenos = int(barra_len * pct / 100)
    barra = "█" * llenos + "░" * (barra_len - llenos)

    print(
        f"\r📤 [{barra}] {pct:5.1f}% | "
        f"{actual:,}/{total:,} | "
        f"{rate:.0f} ev/s | "
        f"ETA: {formatear_tiempo_transcurrido(eta_seg)}",
        end="",
        flush=True,
    )
