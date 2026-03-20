import streamlit as st
import pandas as pd
import os
import plotly.express as px
from dotenv import load_dotenv

# 1. CONFIGURACIÓN INICIAL
load_dotenv()
BUCKET = os.getenv('NOMBRE_BUCKET_INPUT')

st.set_page_config(page_title="NYC Mobility Dashboard", page_icon="🚕", layout="wide")

# 2. FUNCIÓN DE CARGA
@st.cache_data(ttl=600)
def cargar_datos(tabla):
    path = f"s3://{BUCKET}/salida/{tabla}/"
    try:
        return pd.read_parquet(path, engine='pyarrow')
    except Exception as e:
        st.sidebar.error(f"Falla en {tabla}: {e}")
        return pd.DataFrame()

# Cargamos TODAS las tablas Gold
df_mercado = cargar_datos("market_share")
df_trafico = cargar_datos("traffic_speed")
df_propinas = cargar_datos("tips_report")
df_demanda = cargar_datos("mapa_demanda")
df_anual = cargar_datos("evolucion_anual")
df_historico = cargar_datos("resumen_historico")

# 3. BARRA LATERAL (Filtros Dinámicos en Cascada)
st.sidebar.title("Filtros Interactivos")

if not df_mercado.empty and 'year' in df_mercado.columns:
    # Extraemos los años REALES que sobrevivieron a Spark
    anios_reales = sorted(df_mercado['year'].dropna().astype(int).unique().tolist())
    anios_str = [str(a) for a in anios_reales]
    
    anio_sel = st.sidebar.selectbox("📅 Selecciona el Año", ["Todos"] + anios_str)

    # Extraemos los meses REALES dependiendo del año seleccionado
    if anio_sel == "Todos":
        meses_reales = sorted(df_mercado['month'].dropna().astype(int).unique().tolist())
    else:
        filtro_anio = df_mercado[df_mercado['year'] == int(anio_sel)]
        meses_reales = sorted(filtro_anio['month'].dropna().astype(int).unique().tolist())
    
    # Formateamos a dos dígitos (ej. "03")
    meses_str = [f"{m:02d}" for m in meses_reales]
    mes_sel = st.sidebar.selectbox("📆 Selecciona el Mes", ["Todos"] + meses_str)
else:
    st.sidebar.warning("Esperando datos desde S3...")
    anio_sel, mes_sel = "Todos", "Todos"

# 4. LÓGICA DE FILTRADO
def aplicar_filtros(df):
    if df.empty or 'year' not in df.columns: return df
    temp_df = df.copy()
    if anio_sel != "Todos":
        temp_df = temp_df[temp_df['year'] == int(anio_sel)]
    if mes_sel != "Todos":
        temp_df = temp_df[temp_df['month'] == int(mes_sel)] 
    return temp_df

# Aplicamos filtros a todas las tablas
filt_mercado = aplicar_filtros(df_mercado)
filt_trafico = aplicar_filtros(df_trafico)
filt_propinas = aplicar_filtros(df_propinas)
filt_demanda = aplicar_filtros(df_demanda)
filt_anual = aplicar_filtros(df_anual)

# 5. HEADER Y KPIS PRINCIPALES
titulo_tiempo = "Histórico Total (Registro Completo)" if anio_sel == "Todos" else f"Año {anio_sel}"
if mes_sel != "Todos": titulo_tiempo += f" - Mes {mes_sel}"

st.title(f"🗽 Nueva York: Análisis de Movilidad | {titulo_tiempo}")
st.markdown("---")

if not filt_mercado.empty:
    # KPIs Rápidos
    total_viajes = filt_mercado['cantidad_viajes'].sum()
    uber_viajes = filt_mercado[filt_mercado['empresa'] == 'Uber']['cantidad_viajes'].sum()
    lyft_viajes = filt_mercado[filt_mercado['empresa'] == 'Lyft']['cantidad_viajes'].sum()
    
    kpi1, kpi2, kpi3, kpi4 = st.columns(4)
    kpi1.metric("Total de Viajes", f"{total_viajes:,.0f}")
    kpi2.metric("Viajes Uber", f"{uber_viajes:,.0f}")
    kpi3.metric("Viajes Lyft", f"{lyft_viajes:,.0f}")
    
    # El 4to KPI depende de la selección (Histórico vs Filtrado)
    if anio_sel == "Todos" and not df_historico.empty:
        ingresos_totales = df_historico['gran_total_ingresos'][0]
        kpi4.metric("Ingresos Históricos (USD)", f"${ingresos_totales:,.0f}")
    else:
        ingresos_filtro = filt_anual['ingresos_totales'].sum() if not filt_anual.empty else 0
        kpi4.metric("Ingresos del Periodo (USD)", f"${ingresos_filtro:,.0f}")

    st.markdown("---")
    
    # 6. PESTAÑAS (TABS) PARA ORGANIZAR LOS ANÁLISIS
    tab1, tab2, tab3 = st.tabs(["📈 Evolución y Mercado", "⏱️ Operación y Tráfico", "💰 Ingresos y Propinas"])

    # --- TAB 1: EVOLUCIÓN Y MERCADO ---
    with tab1:
        col1, col2 = st.columns([6, 4])
        with col1:
            if anio_sel == "Todos" or mes_sel == "Todos":
                st.subheader("Crecimiento de Viajes (Línea de Tiempo)")
                df_linea = filt_anual.groupby(['year', 'month'])['total_viajes'].sum().reset_index()
                df_linea['fecha'] = pd.to_datetime(df_linea['year'].astype(str) + '-' + df_linea['month'].astype(str).str.zfill(2))
                df_linea = df_linea.sort_values('fecha')
                # AQUI ESTÁ LA CORRECCIÓN CLAVE: x='fecha', y='total_viajes'
                fig_line = px.line(df_linea, x='fecha', y='total_viajes', markers=True, color_discrete_sequence=['#1f77b4'])
                st.plotly_chart(fig_line, use_container_width=True)
            else:
                st.subheader("Demanda por Hora (Mes Seleccionado)")
                df_hora = filt_demanda.groupby('h_recogida')['total_viajes'].sum().reset_index()
                fig_area = px.area(df_hora, x='h_recogida', y='total_viajes', color_discrete_sequence=['#ff7f0e'])
                st.plotly_chart(fig_area, use_container_width=True)

        with col2:
            st.subheader("Cuota de Mercado (Market Share)")
            df_pie = filt_mercado.groupby('empresa')['cantidad_viajes'].sum().reset_index()
            fig_pie = px.pie(df_pie, values='cantidad_viajes', names='empresa', hole=0.4, color_discrete_sequence=['black', '#ff00bf', 'gray'])
            st.plotly_chart(fig_pie, use_container_width=True)
            
            st.subheader("🗃️ Datos Detallados")
            df_mostrar = df_pie.sort_values(by='cantidad_viajes', ascending=False).copy()
            df_mostrar['cantidad_viajes'] = df_mostrar['cantidad_viajes'].apply(lambda x: f"{x:,.0f}")
            st.dataframe(df_mostrar, use_container_width=True, hide_index=True)

    # --- TAB 2: OPERACIÓN Y TRÁFICO ---
    with tab2:
        col3, col4 = st.columns(2)
        with col3:
            st.subheader("Velocidad Promedio por Hora del Día (MPH)")
            if not filt_trafico.empty:
                df_vel = filt_trafico.groupby('h_recogida')['velocidad_promedio'].mean().reset_index()
                fig_vel = px.line(df_vel, x='h_recogida', y='velocidad_promedio', markers=True, color_discrete_sequence=['#2ca02c'])
                fig_vel.update_layout(xaxis_title="Hora del Día", yaxis_title="Millas por Hora")
                st.plotly_chart(fig_vel, use_container_width=True)
        
        with col4:
            st.subheader("Distribución de Demanda por Hora")
            if not filt_demanda.empty:
                df_dem_hora = filt_demanda.groupby('h_recogida')['total_viajes'].sum().reset_index()
                fig_bar_hora = px.bar(df_dem_hora, x='h_recogida', y='total_viajes', color_discrete_sequence=['#9467bd'])
                st.plotly_chart(fig_bar_hora, use_container_width=True)

    # --- TAB 3: INGRESOS Y PROPINAS ---
    with tab3:
        st.subheader("Comportamiento de Propinas por Día de la Semana")
        if not filt_propinas.empty:
            df_prop = filt_propinas.groupby('dia_semana')['porcentaje_propina'].mean().reset_index()
            orden_dias = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
            df_prop['dia_semana'] = pd.Categorical(df_prop['dia_semana'], categories=orden_dias, ordered=True)
            df_prop = df_prop.sort_values('dia_semana')
            
            fig_prop = px.bar(df_prop, x='dia_semana', y='porcentaje_propina', text_auto='.2f', color_discrete_sequence=['#ffcc00'])
            fig_prop.update_layout(yaxis_title="% de Propina vs Viaje Total")
            st.plotly_chart(fig_prop, use_container_width=True)

    # 7. RESUMEN EJECUTIVO DINÁMICO
    st.markdown("---")
    st.subheader("📝 Resumen Ejecutivo")
    
    lider = "Uber" if uber_viajes > lyft_viajes else "Lyft"
    porcentaje_lider = (max(uber_viajes, lyft_viajes) / total_viajes) * 100 if total_viajes > 0 else 0
    
    resumen = f"""
    > **Insights de {titulo_tiempo}:**
    > * Durante este periodo se analizaron **{total_viajes:,.0f}** viajes completados.
    > * La empresa dominante fue **{lider}**, capturando un **{porcentaje_lider:.1f}%** de la demanda total.
    > * Utiliza las pestañas superiores para profundizar en el comportamiento del tráfico por hora y descubrir los patrones de propinas según el día de la semana.
    """
    st.markdown(resumen)

else:
    st.warning("No se encontraron datos para los filtros seleccionados.")