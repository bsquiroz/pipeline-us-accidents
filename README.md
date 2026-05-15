# Pipeline de Detección de Zonas de Alto Riesgo Vial

Pipeline de streaming en tiempo real que procesa el dataset **US Accidents** para identificar y clasificar zonas de alto riesgo vial en Estados Unidos.

## Arquitectura

```
CSV (US Accidents)
      │
      ▼
 [Producer]  ──────►  Kafka (accidents-stream)  ──────►  [Spark Streaming]
                                                                  │
                                                    ┌─────────────┴─────────────┐
                                                    ▼                           ▼
                                            raw_accidents                   alerts
                                                    └─────────────┬─────────────┘
                                                                  ▼
                                                         [Streamlit Dashboard]
```

## Stack tecnológico

| Capa | Tecnología |
|---|---|
| Ingestión | Apache Kafka 7.5 + Zookeeper |
| Procesamiento | Apache Spark (PySpark) 3.5.3 — Structured Streaming |
| Almacenamiento | MongoDB 7.0 |
| Visualización | Streamlit 1.40 + Folium + Plotly |
| Infraestructura | Docker Compose |
| Lenguaje | Python 3.12 |

## Lógica de risk score

Cada accidente recibe una puntuación compuesta:

| Factor | Condición | Puntos |
|---|---|---|
| Severidad | Nivel 4 | +50 |
| Severidad | Nivel 3 | +30 |
| Severidad | Nivel 2 | +10 |
| Clima | Nieve / tormenta / thunder | +20 |
| Clima | Lluvia / niebla / llovizna | +10 |
| Visibilidad | < 1 milla | +15 |
| Visibilidad | < 5 millas | +8 |
| Viento | > 20 mph | +10 |
| Hora | 22:00 – 06:00 | +10 |

**Umbrales de alerta:** `ALTA ≥ 60` · `MEDIA 30–59` · `BAJA < 30`

## Requisitos previos

- Python 3.12
- Java 11 (requerido por Apache Spark — [descargar Adoptium JDK 11](https://adoptium.net/temurin/releases/?version=11))
- `JAVA_HOME` configurado y Java 11 en el `PATH`
- Docker Desktop en ejecución
- Dataset `US_Accidents_March23.csv` en la carpeta `data/`

## Dataset

Descarga el dataset desde Kaggle y coloca el archivo en la carpeta `data/`:

**[US Accidents (March 2023) — Kaggle](https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents)**

```
data/
└── US_Accidents_March23.csv   (~3 GB, ~7.7 millones de registros)
```

## Instalación

```bash
# 1. Crear y activar el entorno virtual
python -m venv venv
source venv/Scripts/activate   # Windows
# source venv/bin/activate     # Linux / macOS

# 2. Instalar dependencias
pip install --upgrade pip
pip install -r requirements.txt

# 3. Configurar variables de entorno
cp .env.example .env
# Edita .env si cambias las credenciales de docker-compose.yml
```

## Uso

### 1. Levantar la infraestructura

```bash
docker compose up -d
```

Esperar hasta que todos los contenedores estén `healthy` (≈ 30 s):

```bash
docker compose ps
```

### 2. Crear el topic de Kafka

```bash
docker exec -it kafka kafka-topics --create \
  --topic accidents-stream \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 3. Iniciar el procesador Spark (terminal 1)

```bash
python src/spark_processor.py
```

Spark se conecta a Kafka y queda escuchando eventos. La primera ejecución descarga los conectores Maven (≈ 2–5 min).

### 4. Iniciar el producer (terminal 2)

```bash
python src/producer.py
```

Lee el CSV y envía eventos a Kafka a 2 000 eventos/segundo. Ctrl+C detiene el envío limpiamente.

### 5. Abrir el dashboard

```bash
streamlit run dashboard/app.py
```

Disponible en [http://localhost:8501](http://localhost:8501).

## Interfaces web

| Servicio | URL | Credenciales |
|---|---|---|
| Streamlit Dashboard | http://localhost:8501 | — |
| Kafka UI | http://localhost:8080 | — |
| Mongo Express | http://localhost:8081 | admin / pass |

## Estructura del proyecto

```
project/
├── dashboard/
│   └── app.py              # Dashboard Streamlit
├── data/
│   └── US_Accidents_March23.csv   # Dataset (no versionado)
├── docker/
│   └── docker-compose.yml  # Kafka, Zookeeper, MongoDB y sus UIs
├── notebooks/
│   └── 01_exploracion.ipynb
├── src/
│   ├── config.py           # Configuración centralizada (puertos, URIs, umbrales)
│   ├── producer.py         # Lee CSV y publica en Kafka
│   ├── spark_processor.py  # Structured Streaming: scoring + escritura a MongoDB
│   └── utils.py
├── requirements.txt
└── .gitignore
```

## Colecciones en MongoDB

| Colección | Contenido |
|---|---|
| `raw_accidents` | Todos los accidentes procesados con su `risk_score` y `nivel_alerta` |
| `alerts` | Solo accidentes con `nivel_alerta == "ALTA"` (risk_score ≥ 60) |

## Configuración

Los principales parámetros se controlan desde [src/config.py](src/config.py):

| Variable | Default | Descripción |
|---|---|---|
| `PRODUCER_RATE_PER_SECOND` | 2000 | Eventos por segundo enviados a Kafka |
| `PRODUCER_MAX_RECORDS` | `None` | Límite de registros (`None` = todo el dataset) |
| `RISK_THRESHOLD_HIGH` | 60 | Umbral para alerta ALTA |
| `RISK_THRESHOLD_MEDIUM` | 30 | Umbral para alerta MEDIA |

## Detener el pipeline

```bash
# Detener producer y Spark con Ctrl+C en cada terminal

# Apagar contenedores (conserva los datos de MongoDB)
docker compose down

# Apagar y borrar datos
docker compose down -v
```