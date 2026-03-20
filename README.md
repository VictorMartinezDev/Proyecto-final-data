# 🚕 NY Taxis Data Lakehouse: Ingeniería de Datos Masivos (2021-2026)

![Dashboard del Proyecto](images/proyecto_dashboard.png)

Este proyecto implementa una arquitectura de **Data Lakehouse** escalable en **AWS** para el procesamiento, limpieza y análisis de más de **25GB de datos históricos** de los taxis de Nueva York (Uber, Lyft y Yellow Cabs). La solución resuelve retos críticos de Big Data como la ingesta orientada a eventos, el *Schema Drift* (cambio de esquemas) y la optimización de costes de cómputo.

---

## 🏗️ Arquitectura del Sistema

La infraestructura se basa en el desacoplamiento total de almacenamiento y cómputo, utilizando un flujo **Event-Driven (EDA)**.

![Arquitectura AWS](images/arquitectura_aws.png)

1.  **Ingesta (S3 + Lambda):** Los datos crudos llegan a un bucket de entrada. Una función **AWS Lambda** se activa por cada evento, organizando los archivos en una estructura de particionamiento dinámico (`year=YYYY/month=MM/`).
2.  **Orquestación (Watcher):** Un demonio en **EC2** monitorea las llegadas y aplica una "Ventana de Gracia" (Debouncing) de 10 minutos para agrupar archivos y optimizar el arranque del motor Spark.
3.  **Procesamiento (PySpark):** Un motor distribuido realiza la limpieza, normalización y agregación de datos, moviéndolos a través de las capas Bronze, Silver y Gold.
4.  **Visualización (Streamlit):** Una interfaz interactiva consume la **Capa Gold** directamente desde S3 para presentar KPIs de negocio en tiempo real.

---

## 🛠️ Retos Técnicos y Soluciones de Ingeniería

### 1. Ingesta Inteligente y Particionamiento Dinámico
Para evitar el "problema de los archivos pequeños" y facilitar el **Partition Discovery** de Spark, la Lambda no solo mueve el archivo, sino que lo renombra y estructura jerárquicamente. Además, genera un "Flag File" en una carpeta de `pendientes/` para desacoplar la velocidad de ingesta del procesamiento.

### 2. Orquestación con "Ventana de Gracia" (`watcher.py`)
Arrancar un clúster de Spark para un solo archivo es ineficiente. El script `watcher.py` implementa una lógica de espera activa:
- Si llega un archivo, espera 10 minutos.
- Si llegan más archivos durante la espera, los acumula en un solo lote (*Batch*).
- Solo entonces ejecuta `pySpark_master.py`, maximizando el rendimiento por ciclo de CPU.

### 3. Reconciliación de Esquemas (Schema Drift)
En 2023, la estructura de los datos de NY cambió. Una lectura directa de Spark fallaría por incompatibilidad de tipos (ej. columnas que pasaron de `Int` a `Double`).
**Solución:** Implementamos una **Carga Granular con Cast Forzoso**. Spark lee mes a mes, aplica un "molde" (esquema objetivo) y une los DataFrames de forma segura mediante `unionByName`.

---

## 📊 Ciclo de Vida del Dato (Medallion Architecture)

| Capa | Descripción | Formato |
| :--- | :--- | :--- |
| **Bronze** | Datos crudos organizados por año/mes en S3. | Parquet |
| **Silver** | Limpieza de outliers (viajes < 0 millas), normalización de tipos y cálculo de KPIs base. | Parquet |
| **Gold** | Tablas analíticas agregadas: Market Share, Velocidad Promedio, Mapa de Demanda. | Parquet (Optimizado) |

---

## 🚀 Proceso de Despliegue (Step-by-Step)

El despliegue sigue una estrategia de desacoplamiento total en AWS:

### 1. Infraestructura y Permisos (IAM & S3)
*   **S3:** Crear un bucket principal con carpetas `/input` (Bronze), `/taxisNY` (Particionado), `/pendientes` (Flags) y `/salida` (Gold).
*   **IAM Roles:** 
    *   `Lambda-S3-Role`: Permisos de lectura/escritura en el bucket.
    *   `EC2-S3-Role`: Permisos de lectura/escritura para que Spark y Streamlit interactúen con el Data Lake.

### 2. Ingesta Serverless (AWS Lambda)
*   Desplegar `lambda_function.py`.
*   Configurar un **S3 Event Notification** en el bucket de entrada (Filtro: `.parquet`) para activar la Lambda automáticamente. Esto garantiza que cada nuevo archivo sea organizado y marcado como "pendiente" para Spark.

### 3. Motor de Cómputo y Orquestación (EC2 + Spark)
*   **Instancia:** Se recomienda una EC2 (mínimo `t3.large`) con Amazon Linux 2023.
*   **Dependencias:** Instalar Java 11, Spark 3.3.4 y las librerías de Python (`pyspark`, `boto3`, `python-dotenv`).
*   **Orquestador:** Configurar `watcher.py` como un servicio de **systemd** para ejecución permanente:
    ```bash
    # /etc/systemd/system/taxi-watcher.service
    [Service]
    ExecStart=/usr/bin/python3 /home/ec2-user/proyecto/watcher.py
    Restart=always
    ```

### 4. Dashboard de Visualización (Streamlit)
*   **Ejecución:** El dashboard se lanza mediante `streamlit run app.py`.
*   **Conectividad:** Utiliza `st.cache_data` para optimizar las consultas a S3 y reducir latencia.
*   **Variables:** Asegurarse de definir `NOMBRE_BUCKET_INPUT` en un archivo `.env` para que la app sepa dónde buscar la Capa Gold.

---

## 💻 Stack Tecnológico

- **Lenguaje:** Python 3.9+
- **Procesamiento Masivo:** PySpark (Apache Spark)
- **Infraestructura:** AWS (S3, Lambda, EC2, IAM)
- **Visualización:** Streamlit + Plotly
- **Orquestación:** Custom Watcher Daemon / Boto3
- **DevOps:** Docker, GitHub Actions (CI/CD)

---

## 📈 Resultados Finales

El sistema permite responder preguntas de negocio críticas:
- **Market Share:** Evolución de la cuota de mercado entre Uber y Lyft.
- **Eficiencia:** Velocidad promedio del tráfico en NY correlacionada con horas punta.
- **Ingresos y Propinas:** Comportamiento de pagos según el día de la semana.

![Dashboard Final](images/proyecto_dashboard.png)

---
Realizado por Victor Manuel Martinez
