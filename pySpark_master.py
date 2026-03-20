import os
import sys
import boto3
import datetime 

# 1. CONFIGURACIÓN DE PAQUETES (Drivers de AWS)
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.hadoop:hadoop-aws:3.3.4,'
    'com.amazonaws:aws-java-sdk-bundle:1.12.262 pyspark-shell'
)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, DoubleType

# 2. BUCKET
BUCKET = os.getenv('NOMBRE_BUCKET_INPUT')
if BUCKET is None:
    print("ERROR: Define la variable de entorno NOMBRE_BUCKET_TAXIS")
    sys.exit(1)

# 3. DESCUBRIMIENTO DINÁMICO DE S3
print("Explorando el Data Lake para descubrir años y meses disponibles...")
s3_client = boto3.client('s3')
paginator = s3_client.get_paginator('list_objects_v2')

estructura_datos = {} 

for page in paginator.paginate(Bucket=BUCKET, Prefix='taxisNY/year=', Delimiter='/'):
    for prefix in page.get('CommonPrefixes', []):
        anio_str = prefix.get('Prefix').split('=')[1].strip('/')
        estructura_datos[anio_str] = []

for anio in estructura_datos.keys():
    prefix_anio = f"taxisNY/year={anio}/month="
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix_anio, Delimiter='/'):
        for prefix in page.get('CommonPrefixes', []):
            mes_str = prefix.get('Prefix').split('=')[2].strip('/')
            estructura_datos[anio].append(mes_str)

if not estructura_datos:
    print("No se encontraron datos en S3.")
    sys.exit(1)

# 4. ESQUEMA DE RECONCILIACIÓN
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

# 5. SESIÓN DE SPARK
spark = SparkSession.builder \
    .appName("Procesamiento_Proyecto_final") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .config("spark.sql.codegen.wholeStage", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print(f"Iniciando Carga Granular en: {BUCKET}")

try:
    df_maestro = None

    # LECTURA MES A MES PARA EVITAR CHOQUES DE ESQUEMA
    for anio, meses in sorted(estructura_datos.items()):
        for mes in sorted(meses):
            path = f"s3a://{BUCKET}/taxisNY/year={anio}/month={mes}/taxi.parquet"
            try:
                df_mes = spark.read.parquet(path)
                
                # Forzamos los tipos de datos correctos inmediatamente
                cols_finales = []
                for col_name, col_type in ESQUEMA_OBJETIVO.items():
                    if col_name in df_mes.columns:
                        cols_finales.append(F.col(col_name).cast(col_type).alias(col_name))
                
                df_mes_limpio = df_mes.select(cols_finales)

                if df_maestro is None:
                    df_maestro = df_mes_limpio
                else:
                    df_maestro = df_maestro.unionByName(df_mes_limpio, allowMissingColumns=True)
                
                print(f"Cargado y homogeneizado: {anio}-{mes}")
            except Exception as e:
                print(f"Error leyendo {anio}-{mes}, saltando. Detalles: {e}")

    if df_maestro is None:
        raise Exception("No se pudo cargar ningún dato.")

    # 6. CAPA SILVER: LIMPIEZA Y CERCO DE SEGURIDAD DINÁMICO
    anio_actual = datetime.datetime.now().year
    print(f"Ejecutando limpieza Silver (Filtro seguro: 2020 hasta {anio_actual})...")
    
    df_silver = df_maestro.withColumn("total_pago", 
        F.col("base_passenger_fare") + F.col("tolls") + F.col("tips") + F.col("sales_tax") + F.col("congestion_surcharge")
    ) \
    .withColumn("h_recogida", F.hour("pickup_datetime")) \
    .withColumn("dia_semana", F.date_format("pickup_datetime", "EEEE")) \
    .withColumn("duracion_min", (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60) \
    .withColumn("year", F.year("pickup_datetime")) \
    .withColumn("month", F.month("pickup_datetime")) \
    .filter(
        (F.col("duracion_min") > 0) & 
        (F.col("trip_miles") > 0) & 
        (F.col("total_pago") > 0) &
        (F.col("year").between(2020, anio_actual)) # <--- EL FILTRO DINÁMICO
    )

    # 7. CAPA GOLD: INDICADORES AGRUPADOS POR AÑO Y MES
    print("📊 Generando reportes Gold dinámicos para el Dashboard...")

    df_demanda = df_silver.groupBy("year", "month", "PULocationID", "h_recogida").count().withColumnRenamed("count", "total_viajes")
    
    df_propinas = df_silver.groupBy("year", "month", "dia_semana").agg(F.avg(F.col("tips") / F.col("total_pago") * 100).alias("porcentaje_propina"))
    
    df_trafico = df_silver.withColumn("velocidad_mph", (F.col("trip_miles") / (F.col("duracion_min") / 60))) \
        .filter(F.col("velocidad_mph") < 100).groupBy("year", "month", "h_recogida").agg(F.avg("velocidad_mph").alias("velocidad_promedio"))

    df_mercado = df_silver.withColumn("empresa", 
        F.when(F.col("hvfhs_license_num") == "HV0003", "Uber").when(F.col("hvfhs_license_num") == "HV0005", "Lyft").otherwise("Otros")) \
        .groupBy("year", "month", "empresa").count().withColumnRenamed("count", "cantidad_viajes")

    df_anual = df_silver.groupBy("year", "month").agg(
        F.count("*").alias("total_viajes"),
        F.sum("total_pago").alias("ingresos_totales"),
        F.avg("trip_miles").alias("distancia_promedio")
    ).orderBy("year", "month")

    # Resumen histórico global absoluto
    df_historico = df_silver.agg(
        F.count("*").alias("gran_total_viajes"),
        F.sum("total_pago").alias("gran_total_ingresos"),
        F.sum("trip_miles").alias("total_millas_recorridas")
    )

    # 8. ESCRITURA FINAL EN S3
    print("scribiendo resultados finales en S3...")
    analisis_dict = {
        "mapa_demanda": df_demanda,
        "tips_report": df_propinas,
        "traffic_speed": df_trafico,
        "market_share": df_mercado,
        "evolucion_anual": df_anual,
        "resumen_historico": df_historico
    }

    for nombre, df_res in analisis_dict.items():
        # Reparticionamos a 1 para optimizar la lectura en Streamlit
        df_res.coalesce(1).write.mode("overwrite").parquet(f"s3a://{BUCKET}/salida/{nombre}/")
        print(f"Guardado exitosamente: {nombre}")

    print("\n El Data Lake está procesado y el Dashboard está listo.")

except Exception as e:
    print(f"Error crítico en la ejecución final: {e}")
