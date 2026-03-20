import os
import time
import subprocess
import boto3
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()
BUCKET = os.getenv('NOMBRE_BUCKET_INPUT')
PREFIX_PENDIENTES = "pendientes/"
TIEMPO_GRACIA_MINUTOS = 10  # <--- Tiempo de espera antes de arrancar Spark

s3_client = boto3.client('s3')

def log_mensaje(mensaje):
    hora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{hora}] WATCHER: {mensaje}")

def buscar_archivos_pendientes():
    try:
        respuesta = s3_client.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX_PENDIENTES)
        if 'Contents' in respuesta:
            return [obj['Key'] for obj in respuesta['Contents'] if obj['Key'].endswith('.txt')]
        return []
    except Exception as e:
        log_mensaje(f"Error al conectar con S3: {e}")
        return []

def borrar_archivos_procesados(archivos):
    for archivo in archivos:
        try:
            s3_client.delete_object(Bucket=BUCKET, Key=archivo)
            log_mensaje(f"✅ Eliminado de pendientes: {archivo}")
        except Exception as e:
            log_mensaje(f"Error al eliminar {archivo}: {e}")

def ejecutar_pyspark():
    log_mensaje("Iniciando procesamiento pesado con PySpark...")
    try:
        resultado = subprocess.run(["python3", "pySpark_master.py"], capture_output=True, text=True)
        if resultado.returncode == 0:
            log_mensaje("PySpark finalizó con éxito.")
            return True
        else:
            log_mensaje("PySpark falló.")
            print(resultado.stderr)
            return False
    except Exception as e:
        log_mensaje(f"Error crítico al intentar ejecutar Spark: {e}")
        return False

if __name__ == "__main__":
    log_mensaje(f"Iniciando vigilancia en s3://{BUCKET}/{PREFIX_PENDIENTES}")

    while True:
        pendientes = buscar_archivos_pendientes()
        
        if pendientes:
            log_mensaje(f"¡Detecté {len(pendientes)} archivo(s) nuevo(s)!")
            log_mensaje(f"Esperando {TIEMPO_GRACIA_MINUTOS} minutos por si llegan más archivos en grupo...")
            
            # La Ventana de Gracia: Pausa inteligente
            time.sleep(TIEMPO_GRACIA_MINUTOS * 60)
            
            # Volvemos a leer S3 por si llegaron más archivos en esos 10 minutos
            pendientes_finales = buscar_archivos_pendientes()
            log_mensaje(f"Lista final para esta ronda: {len(pendientes_finales)} archivo(s). ¡Arrancando motor!")
            
            # Ejecutamos (esto bloquea el script 3 horas o lo que tarde)
            exito = ejecutar_pyspark()
            
            # Limpiamos todos los archivos que procesamos
            if exito:
                borrar_archivos_procesados(pendientes_finales)
            else:
                log_mensaje("No se borraron los archivos porque Spark falló.")
                
            log_mensaje("Volviendo a modo vigilancia...")
        
        # El ciclo normal de vigilancia
        time.sleep(60)
