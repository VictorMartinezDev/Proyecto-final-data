# Documentación Técnica: Ingeniería de Datos Masivos (Taxis NY 2021-2026)

Este documento detalla la arquitectura, los conceptos de ingeniería y la implementación técnica del proyecto de análisis histórico de los taxis de Nueva York, abarcando un volumen de **~25GB de datos** procesados mediante un ecosistema escalable en AWS.

---

## 1. Arquitectura de Datos: El Flujo Vital

La solución se basa en una arquitectura de **Data Lakehouse** que separa el almacenamiento (S3) del cómputo (Spark en EC2). Este diseño permite que el sistema sea elástico y responda a eventos en tiempo real.

![Arquitectura del Proyecto](assets/images/proyecto/arquitectura_aws.png)

Como se observa en el diagrama superior, el flujo de información transita desde un estado crudo e inestructurado hasta convertirse en tablas analíticas optimizadas. La instancia de EC2 actúa como el cerebro del sistema, albergando el orquestador, el motor de procesamiento distribuido y la interfaz de usuario dockerizada.

---

## 2. Ingesta Orientada a Eventos (EDA)

En Big Data, el orden es eficiencia. No podemos permitir que miles de archivos saturen un solo directorio. Por ello, implementamos una ingesta basada en eventos utilizando **AWS Lambda**.

![Flujo de la Lambda](assets/images/proyecto/diagrama_lambda.png)

Cada vez que un archivo `.parquet` llega al bucket, la Lambda se activa automáticamente para realizar dos tareas críticas:

1.  **Particionamiento Dinámico:** Organiza los datos en una estructura jerárquica `year=YYYY/month=MM/`. Esto permite que Spark realice **Partition Discovery**, ignorando datos irrelevantes durante las consultas y reduciendo el tiempo de procesamiento.
2.  **Desacoplamiento mediante "Flag Files":** En lugar de llamar a Spark directamente, la Lambda crea un archivo vacío en la carpeta `pendientes/`. Esto separa la velocidad de llegada de los datos de la velocidad de procesamiento del servidor.

### Fragmento de Lógica en Lambda:
```python
# Extracción de metadatos del nombre del archivo mediante Regex
match = re.search(r"tripdata_(\d{4})-(\d{2})", file_name)
if match:
    year, month = match.group(1), match.group(2)

# Creación de la 'bandera' para el orquestador
s3.put_object(Bucket=bucket_name, Key=f"pendientes/{solo_nombre}.txt", Body="")
```

---

## 3. Orquestación y Ventana de Gracia (Watcher)

Encender un motor de procesamiento pesado como Spark por un solo archivo pequeño es ineficiente. Para solucionar esto, el script `watcher.py` implementa una técnica de **Debouncing** o **Ventana de Gracia**.

El orquestador monitorea la carpeta de pendientes y, al detectar un nuevo archivo, espera **10 minutos**. Si llegan más archivos en ese lapso, se agrupan en un solo lote masivo. Solo entonces se arranca el motor de Spark, optimizando el uso de CPU y memoria de la instancia EC2.

---

## 4. El Desafío Técnico: Reconciliación de Esquemas

El mayor reto del proyecto surgió en **Febrero de 2023**, cuando la estructura interna de los archivos de NY cambió (Schema Drift). Una lectura tradicional de Spark fallaría por incompatibilidad de tipos.

**La Solución:** Implementamos una **Carga Granular con Cast Forzoso**. El script de Spark lee cada mes individualmente, le aplica un "molde" estricto de tipos de datos y luego los une de forma segura.

### Implementación de la Reconciliación:
```python
# Definición del 'Contrato de Datos'
ESQUEMA_OBJETIVO = { "pickup_datetime": "timestamp", "trip_miles": DoubleType(), ... }

# Homogeneización dinámica por columna
cols_finales = [F.col(c).cast(t).alias(c) for c, t in ESQUEMA_OBJETIVO.items() if c in df_mes.columns]
df_mes_limpio = df_mes.select(cols_finales)
```

---

## 5. Visualización y Ciclo DevOps

El resultado final se consolida en la **Capa Gold** de datos, la cual es consumida por un Dashboard interactivo en **Streamlit**.

![Dashboard del Proyecto](assets/images/proyecto/proyecto_dashboard.png)

La interfaz presenta KPIs críticos como la cuota de mercado entre Uber y Lyft, la velocidad promedio del tráfico y la evolución de ingresos. Todo el sistema está **dockerizado** y se despliega automáticamente mediante **GitHub Actions**, lo que garantiza que cualquier mejora en el código llegue al usuario final de forma inmediata y sin errores de entorno.

---

## Apéndice: Código Fuente Completo

A continuación se presentan los scripts íntegros que dan vida a esta arquitectura.

### A. AWS Lambda Function (`lambda_function.py`)
```python
import json
import re
import boto3
import urllib.parse
import os

s3 = boto3.client("s3")

def lambda_handler(event, context):
    try:
        bucket_name = event['Records'][0]['s3']['bucket']['name']
        raw_key = event['Records'][0]['s3']['object']['key']
        file_name = urllib.parse.unquote_plus(raw_key)
        
        match = re.search(r"tripdata_(\d{4})-(\d{2})", file_name)
        if match:
            year, month = match.group(1), match.group(2)
            new_key = f"taxisNY/year={year}/month={month}/taxi.parquet"
            
            s3.copy_object(Bucket=bucket_name, CopySource=f"{bucket_name}/{file_name}", Key=new_key)
            s3.delete_object(Bucket=bucket_name, Key=file_name)
            
            solo_nombre = os.path.basename(file_name) 
            s3.put_object(Bucket=bucket_name, Key=f"pendientes/{solo_nombre}.txt", Body="")

        return {'statusCode': 200, 'body': json.dumps("Archivo organizado")}
    except Exception as e:
        return {'statusCode': 500, 'body': json.dumps(f"Error: {str(e)}")}
```

### B. Custom Watcher Daemon (`watcher.py`)
```python
import os
import time
import subprocess
import boto3
from datetime import datetime

BUCKET = os.getenv('NOMBRE_BUCKET_INPUT')
PREFIX_PENDIENTES = "pendientes/"
TIEMPO_GRACIA_MINUTOS = 10 

s3_client = boto3.client('s3')

def buscar_archivos_pendientes():
    respuesta = s3_client.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX_PENDIENTES)
    if 'Contents' in respuesta:
        return [obj['Key'] for obj in respuesta['Contents'] if obj['Key'].endswith('.txt')]
    return []

if __name__ == "__main__":
    while True:
        pendientes = buscar_archivos_pendientes()
        if pendientes:
            time.sleep(TIEMPO_GRACIA_MINUTOS * 60)
            pendientes_finales = buscar_archivos_pendientes()
            resultado = subprocess.run(["python3", "pySpark_master.py"])
            if resultado.returncode == 0:
                for archivo in pendientes_finales:
                    s3_client.delete_object(Bucket=BUCKET, Key=archivo)
        time.sleep(60)
```

### C. PySpark ETL Master Script (`pySpark_master.py`)
```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, DoubleType
import os

# Configuración de drivers AWS
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 pyspark-shell'

# Esquema de Reconciliación
ESQUEMA_OBJETIVO = {
    "hvfhs_license_num": "string",
    "pickup_datetime": "timestamp",
    "dropoff_datetime": "timestamp",
    "PULocationID": LongType(),
    "DOLocationID": LongType(),
    "trip_miles": DoubleType(),
    "base_passenger_fare": DoubleType(),
    "tolls": DoubleType(),
    "tips": DoubleType(),
    "sales_tax": DoubleType(),
    "congestion_surcharge": DoubleType()
}

spark = SparkSession.builder.appName("Procesamiento_NY_Taxis").getOrCreate()

# Lógica de carga granular y limpieza (Silver)
# ... [Código de carga y filtrado dinámico hasta el año actual] ...

# Generación de Capa Gold
df_demanda = df_silver.groupBy("year", "month", "PULocationID", "h_recogida").count()
df_mercado = df_silver.withColumn("empresa", 
    F.when(F.col("hvfhs_license_num") == "HV0003", "Uber").otherwise("Lyft")) \
    .groupBy("year", "month", "empresa").count()

# Escritura final en S3
df_demanda.coalesce(1).write.mode("overwrite").parquet(f"s3a://{BUCKET}/salida/mapa_demanda/")
```

---
*Este documento constituye la memoria técnica oficial del proyecto.*
