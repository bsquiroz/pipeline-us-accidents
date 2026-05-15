import sys
from pathlib import Path
from datetime import datetime

# Agregar src/ al path para importar config
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient
import folium
from folium.plugins import HeatMap, MarkerCluster
from streamlit_folium import st_folium

from config import (
    MONGO_URI,
    MONGO_DATABASE,
    MONGO_COLLECTION_RAW,
    MONGO_COLLECTION_ALERTS,
)

# ============================================================
# CONFIGURACIÓN DE LA PÁGINA
# ============================================================
st.set_page_config(
    page_title="🚗 Traffic Risk Dashboard",
    page_icon="🚦",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: bold;
        background: linear-gradient(120deg, #e74c3c, #e67e22);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        padding: 1rem;
    }
    div[data-testid="metric-container"] {
        background-color: #f8f9fa;
        border: 1px solid #e0e0e0;
        padding: 10px;
        border-radius: 10px;
    }
</style>
""", unsafe_allow_html=True)


# ============================================================
# CONEXIÓN A MONGODB
# ============================================================
@st.cache_resource
def conectar_mongo():
    return MongoClient(MONGO_URI)


def obtener_db():
    return conectar_mongo()[MONGO_DATABASE]


# ============================================================
# CONSULTAS A MONGODB
# ============================================================
@st.cache_data(ttl=5)
def cargar_estadisticas():
    db = obtener_db()
    raw = db[MONGO_COLLECTION_RAW]
    alerts = db[MONGO_COLLECTION_ALERTS]

    total = raw.estimated_document_count()
    total_alertas = alerts.estimated_document_count()

    pipeline_alertas = [{"$group": {"_id": "$nivel_alerta", "count": {"$sum": 1}}}]
    niveles = {x["_id"]: x["count"] for x in raw.aggregate(pipeline_alertas)}

    pipeline_sev = [{"$group": {"_id": "$Severity", "count": {"$sum": 1}}}]
    severidades = {x["_id"]: x["count"] for x in raw.aggregate(pipeline_sev)}

    return {
        "total": total,
        "total_alertas": total_alertas,
        "niveles": niveles,
        "severidades": severidades,
    }


@st.cache_data(ttl=5)
def cargar_muestra_mapa(limite=2000):
    """Trae accidentes con coordenadas válidas para el mapa."""
    db = obtener_db()
    cursor = (
        db[MONGO_COLLECTION_RAW]
        .find(
            {
                "Start_Lat": {"$ne": None, "$exists": True},
                "Start_Lng": {"$ne": None, "$exists": True},
            },
            {
                "Start_Lat": 1, "Start_Lng": 1,
                "risk_score": 1, "Severity": 1,
                "City": 1, "State": 1, "nivel_alerta": 1,
            },
        )
        .limit(limite)
    )
    docs = list(cursor)

    if not docs:
        return pd.DataFrame()

    df = pd.DataFrame(docs)
    df = df.dropna(subset=["Start_Lat", "Start_Lng"])
    # Filtrar a USA continental
    df = df[(df["Start_Lat"].between(20, 50)) & (df["Start_Lng"].between(-130, -65))]
    df["risk_score"] = pd.to_numeric(df["risk_score"], errors="coerce").fillna(1)
    return df


@st.cache_data(ttl=5)
def cargar_alertas_mapa(limite=200):
    """Trae solo alertas ALTAS para marcarlas individualmente."""
    db = obtener_db()
    cursor = (
        db[MONGO_COLLECTION_ALERTS]
        .find(
            {
                "Start_Lat": {"$ne": None, "$exists": True},
                "Start_Lng": {"$ne": None, "$exists": True},
            },
            {
                "Start_Lat": 1, "Start_Lng": 1,
                "risk_score": 1, "Severity": 1,
                "City": 1, "State": 1, "Weather_Condition": 1,
            },
        )
        .limit(limite)
    )
    docs = list(cursor)
    if not docs:
        return pd.DataFrame()
    df = pd.DataFrame(docs)
    df = df.dropna(subset=["Start_Lat", "Start_Lng"])
    df = df[(df["Start_Lat"].between(20, 50)) & (df["Start_Lng"].between(-130, -65))]
    return df


@st.cache_data(ttl=5)
def cargar_por_estado(top_n=15):
    db = obtener_db()
    pipeline = [
        {"$group": {
            "_id": "$State", "total": {"$sum": 1},
            "alertas_altas": {"$sum": {"$cond": [{"$eq": ["$nivel_alerta", "ALTA"]}, 1, 0]}}
        }},
        {"$sort": {"total": -1}},
        {"$limit": top_n},
    ]
    return list(db[MONGO_COLLECTION_RAW].aggregate(pipeline))


@st.cache_data(ttl=5)
def cargar_por_clima(top_n=10):
    db = obtener_db()
    pipeline = [
        {"$match": {"Weather_Condition": {"$ne": None}}},
        {"$group": {
            "_id": "$Weather_Condition", "total": {"$sum": 1},
            "score_promedio": {"$avg": "$risk_score"}
        }},
        {"$sort": {"total": -1}},
        {"$limit": top_n},
    ]
    return list(db[MONGO_COLLECTION_RAW].aggregate(pipeline))


@st.cache_data(ttl=5)
def cargar_alertas_recientes(limite=10):
    db = obtener_db()
    cursor = (
        db[MONGO_COLLECTION_ALERTS]
        .find({}, {"_id": 0})
        .sort("processed_at", -1)
        .limit(limite)
    )
    return list(cursor)


# ============================================================
# FUNCIÓN DE CONSTRUCCIÓN DEL MAPA (CACHEADA POR DATOS)
# ============================================================
@st.cache_data(ttl=10)
def construir_mapa_html(_df_heat, _df_alerts):
    """
    Construye el mapa Folium y devuelve su HTML.
    Cachear el HTML evita re-renderizar en cada interacción.
    El underscore en _df indica a Streamlit que no debe hashear los DFs.
    """
    # Crear mapa centrado en USA
    mapa = folium.Map(
        location=[39.5, -98.35],
        zoom_start=4,
        tiles="CartoDB positron",
    )

    # 1. Capa de HEAT MAP con todos los puntos
    if not _df_heat.empty:
        puntos_heat = [
            [row["Start_Lat"], row["Start_Lng"], max(row["risk_score"], 1)]
            for _, row in _df_heat.iterrows()
        ]
        HeatMap(
            puntos_heat,
            radius=15,
            blur=20,
            max_zoom=10,
            min_opacity=0.3,
            gradient={0.2: "blue", 0.4: "lime", 0.6: "orange", 0.8: "red"},
        ).add_to(mapa)

    # 2. Capa de MARCADORES para alertas ALTAS (con clustering)
    if not _df_alerts.empty:
        cluster = MarkerCluster(name="🚨 Alertas ALTAS").add_to(mapa)
        for _, row in _df_alerts.iterrows():
            popup_html = f"""
            <b>🚨 ALERTA ALTA</b><br>
            <b>Ciudad:</b> {row.get('City', 'N/A')}, {row.get('State', 'N/A')}<br>
            <b>Severidad:</b> {row.get('Severity', 'N/A')}<br>
            <b>Risk Score:</b> {row.get('risk_score', 'N/A')}<br>
            <b>Clima:</b> {row.get('Weather_Condition', 'N/A')}
            """
            folium.CircleMarker(
                location=[row["Start_Lat"], row["Start_Lng"]],
                radius=6,
                popup=folium.Popup(popup_html, max_width=250),
                color="darkred",
                fill=True,
                fillColor="red",
                fillOpacity=0.7,
            ).add_to(cluster)

    folium.LayerControl().add_to(mapa)
    return mapa._repr_html_()


# ============================================================
# SIDEBAR
# ============================================================
with st.sidebar:
    st.title("🚦 Control Panel")
    st.markdown("---")

    auto_refresh = st.checkbox("🔄 Auto-refresh (10s)", value=False,
                                help="Recarga el dashboard cada 10 segundos")

    if st.button("🔃 Refrescar ahora", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.markdown("---")
    st.caption(f"⏱️ {datetime.now().strftime('%H:%M:%S')}")


# ============================================================
# HEADER
# ============================================================
st.markdown('<div class="main-header">🚗 Traffic Risk Dashboard 🚦</div>', unsafe_allow_html=True)
st.markdown("##### Monitoreo de zonas de alto riesgo vial en tiempo real")

# ============================================================
# CARGA DE DATOS
# ============================================================
try:
    stats = cargar_estadisticas()
except Exception as e:
    st.error(f"❌ Error conectando a MongoDB: {e}")
    st.stop()

if stats["total"] == 0:
    st.warning("⚠️ No hay datos en MongoDB. Ejecuta producer + spark_processor.")
    st.stop()

# ============================================================
# KPIs
# ============================================================
col1, col2, col3, col4 = st.columns(4)

total = stats["total"]
alertas_altas = stats["niveles"].get("ALTA", 0)
alertas_medias = stats["niveles"].get("MEDIA", 0)
alertas_bajas = stats["niveles"].get("BAJA", 0)
pct_alto = (alertas_altas / total * 100) if total > 0 else 0

with col1:
    st.metric("📊 Total Procesados", f"{total:,}")
with col2:
    st.metric("🚨 Alertas ALTAS", f"{alertas_altas:,}", delta=f"{pct_alto:.2f}%", delta_color="inverse")
with col3:
    st.metric("⚠️ Alertas MEDIAS", f"{alertas_medias:,}")
with col4:
    sev4 = stats["severidades"].get(4, 0)
    st.metric("💥 Severidad 4", f"{sev4:,}")

st.markdown("---")

# ============================================================
# MAPA INTERACTIVO CON FOLIUM (HEAT MAP + MARCADORES)
# ============================================================
st.subheader("🗺️ Mapa de Calor de Accidentes + Alertas ALTAS")
st.caption("🔥 Zonas calientes = mayor concentración de accidentes  |  🔴 Marcadores = alertas individuales (haz clic para ver detalle)")

df_heat = cargar_muestra_mapa(limite=2000)
df_alerts_mapa = cargar_alertas_mapa(limite=200)

if df_heat.empty and df_alerts_mapa.empty:
    st.warning("⚠️ No hay accidentes con coordenadas válidas en MongoDB.")
else:
    # Construir y mostrar el mapa
    mapa_html = construir_mapa_html(df_heat, df_alerts_mapa)
    st.components.v1.html(mapa_html, height=550, scrolling=False)

st.markdown("---")

# ============================================================
# DISTRIBUCIONES
# ============================================================
col_a, col_b = st.columns(2)

with col_a:
    st.subheader("📊 Distribución por Nivel de Alerta")
    niveles_data = pd.DataFrame([
        {"Nivel": "ALTA", "Cantidad": alertas_altas},
        {"Nivel": "MEDIA", "Cantidad": alertas_medias},
        {"Nivel": "BAJA", "Cantidad": alertas_bajas},
    ])
    fig = px.pie(
        niveles_data, values="Cantidad", names="Nivel",
        color="Nivel",
        color_discrete_map={"ALTA": "#e74c3c", "MEDIA": "#f39c12", "BAJA": "#2ecc71"},
        hole=0.4,
    )
    fig.update_traces(textposition="inside", textinfo="percent+label")
    fig.update_layout(height=400, margin=dict(t=10, b=10))
    st.plotly_chart(fig, use_container_width=True)

with col_b:
    st.subheader("💢 Distribución por Severidad")
    sev_data = pd.DataFrame([
        {"Severidad": f"Sev {k}", "Cantidad": v}
        for k, v in sorted(stats["severidades"].items())
        if k is not None
    ])
    if not sev_data.empty:
        fig_sev = px.bar(
            sev_data, x="Severidad", y="Cantidad",
            color="Severidad",
            color_discrete_sequence=["#2ecc71", "#f1c40f", "#e67e22", "#e74c3c"],
        )
        fig_sev.update_layout(showlegend=False, height=400, margin=dict(t=10, b=10))
        st.plotly_chart(fig_sev, use_container_width=True)

st.markdown("---")

# ============================================================
# TOP ESTADOS + CLIMA
# ============================================================
col_est, col_cli = st.columns(2)

with col_est:
    st.subheader("🏛️ Top 15 Estados")
    estados = cargar_por_estado(top_n=15)
    if estados:
        df_est = pd.DataFrame(estados)
        df_est.columns = ["Estado", "Total", "Alertas Altas"]
        df_est = df_est.sort_values("Total", ascending=True)

        fig_est = go.Figure()
        fig_est.add_trace(go.Bar(y=df_est["Estado"], x=df_est["Total"],
                                  orientation="h", name="Total", marker_color="steelblue"))
        fig_est.add_trace(go.Bar(y=df_est["Estado"], x=df_est["Alertas Altas"],
                                  orientation="h", name="Alertas ALTAS", marker_color="crimson"))
        fig_est.update_layout(
            barmode="overlay", height=500, margin=dict(t=10, b=10),
            xaxis_title="Cantidad",
            legend=dict(orientation="h", yanchor="bottom", y=1.02),
        )
        st.plotly_chart(fig_est, use_container_width=True)

with col_cli:
    st.subheader("🌤️ Top Condiciones Climáticas")
    climas = cargar_por_clima(top_n=10)
    if climas:
        df_cli = pd.DataFrame(climas)
        df_cli.columns = ["Clima", "Total", "Risk Score Promedio"]
        df_cli["Risk Score Promedio"] = df_cli["Risk Score Promedio"].round(1)

        fig_cli = px.bar(
            df_cli.sort_values("Total", ascending=True),
            x="Total", y="Clima", orientation="h",
            color="Risk Score Promedio",
            color_continuous_scale="RdYlGn_r",
            text="Total",
        )
        fig_cli.update_layout(height=500, margin=dict(t=10, b=10))
        fig_cli.update_traces(textposition="outside")
        st.plotly_chart(fig_cli, use_container_width=True)

st.markdown("---")

# ============================================================
# ÚLTIMAS ALERTAS
# ============================================================
st.subheader("🚨 Últimas Alertas ALTAS")
alertas = cargar_alertas_recientes(limite=10)

if alertas:
    df_alert = pd.DataFrame(alertas)
    columnas_mostrar = [c for c in [
        "Start_Time", "Severity", "City", "State",
        "Weather_Condition", "Visibility(mi)", "Wind_Speed(mph)",
        "risk_score", "nivel_alerta"
    ] if c in df_alert.columns]
    st.dataframe(df_alert[columnas_mostrar], use_container_width=True, hide_index=True)
else:
    st.info("No hay alertas ALTAS registradas.")

# ============================================================
# AUTO-REFRESH (10s, no 5s, porque el mapa es pesado)
# ============================================================
if auto_refresh:
    import time
    time.sleep(10)
    st.rerun()