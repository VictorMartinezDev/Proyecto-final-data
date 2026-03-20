import json
import re
import boto3
import urllib.parse
import os

s3 = boto3.client("s3")

def lambda_handler(event, context):
    
    try:
        #Extraemos datos del evento
        bucket_name = event['Records'][0]['s3']['bucket']['name']
        #Limpiamos el nombre del archivo (Key) por si trae caracteres raros
        raw_key = event['Records'][0]['s3']['object']['key']
        file_name = urllib.parse.unquote_plus(raw_key)
        
        print(f"Archivo detectado: {file_name} en el bucket: {bucket_name}")

        #Obtenemos año y mes
        match = re.search(r"tripdata_(\d{4})-(\d{2})", file_name)
        
        if match:
            year = match.group(1)
            month = match.group(2)
            print(f"Datos extraídos: Año {year}, Mes {month}")
        else:
            print("Error: El formato del archivo no coincide con lo esperado.")
            return {
                'statusCode': 422,
                'body': json.dumps("Formato de nombre incorrecto")
            }

        #Definimos la ruta de origen y destino
        source_path = f"{bucket_name}/{file_name}"
        new_key = f"taxisNY/year={year}/month={month}/taxi.parquet"

        #Copiamos el archivo con esto aseguramos que la operación se haga del lado del servidor directamente.
        print(f"Copiando de {file_name} a {new_key}...")
        s3.copy_object(
            Bucket=bucket_name,
            CopySource=source_path,
            Key=new_key
        )

        #Eliminamos el archivo original de la carpeta input
        print("Eliminando archivo original de input")
        s3.delete_object(
            Bucket=bucket_name,
            Key=file_name
        )

        solo_nombre = os.path.basename(file_name) 

        s3.put_object(
            Bucket=bucket_name,
            Key=f"pendientes/{solo_nombre}.txt",
            Body=""
        )

        return {
            'statusCode': 200,
            'body': json.dumps(f"Archivo de {month}/{year} organizado y agregado a pendientes")
        }
        
    except Exception as e:
        print(f"Error inesperado: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps(f"Error interno en la Lambda")
        }