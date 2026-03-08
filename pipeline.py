import os
import re
import pandas as pd
import logging
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, Table, MetaData
from sqlalchemy.dialects.postgresql import insert as pg_insert
from datetime import datetime, date

load_dotenv()  # No sobreescribe vars ya definidas en el entorno (Docker)

# Configuración de Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler("pipeline.log"), logging.StreamHandler()]
)

# Variables de entorno inyectadas por Docker
DB_USER = os.getenv('DB_USER')
DB_PASS = os.getenv('DB_PASS')
DB_HOST = os.getenv('DB_HOST')
DB_PORT = os.getenv('DB_PORT')
DB_NAME = os.getenv('DB_NAME')
PIPELINE_NAME = 'ETL_Carga_Usuarios'
EMAIL_REGEX = re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')

def registrar_log_db(engine, estado, filas_procesadas=0, filas_rechazadas=0, error_msg=None, start_time=None):
    """Registra el resultado de la ejecución en PostgreSQL."""
    end_time = datetime.now()
    log_query = text("""
        INSERT INTO pipeline_logs
        (nombre_pipeline, estado, filas_procesadas, filas_rechazadas, mensaje_error, fecha_inicio, fecha_fin)
        VALUES (:nombre_pipeline, :estado, :filas_procesadas, :filas_rechazadas, :mensaje_error, :fecha_inicio, :fecha_fin)
    """)
    try:
        with engine.begin() as conn:
            conn.execute(log_query, {
                'nombre_pipeline': PIPELINE_NAME,
                'estado': estado,
                'filas_procesadas': filas_procesadas,
                'filas_rechazadas': filas_rechazadas,
                'mensaje_error': error_msg or '',
                'fecha_inicio': start_time,
                'fecha_fin': end_time,
            })
        logging.info("Registro de trazabilidad guardado en PostgreSQL.")
    except Exception as e:
        logging.error(f"Error al guardar log en DB: {e}")

def extraer_datos():
    """Extrae datos del CSV de origen."""
    logging.info("Extrayendo datos CSV...")
    return pd.read_csv('datos_origen.csv')

def extraer_enriquecimiento():
    """Extrae datos de enriquecimiento desde JSON (pais, ciudad por email)."""
    logging.info("Extrayendo datos de enriquecimiento JSON...")
    df = pd.read_json('datos_enriquecimiento.json')
    df['email'] = df['email'].str.lower().str.strip()
    return df

def aplicar_calidad_datos(df):
    """Aplica reglas de calidad y limpieza sobre el DataFrame."""
    logging.info("Iniciando validación y limpieza de datos...")
    total_inicial = len(df)
    
    # Limpieza base
    df = df.drop_duplicates(subset=['email'])
    df = df.dropna(subset=['nombre', 'email'])
    df['email'] = df['email'].str.lower().str.strip()
    df['nombre'] = df['nombre'].str.strip().str.title()
    df['fecha_registro'] = pd.to_datetime(df['fecha_registro'], errors='coerce').dt.date
    df = df.dropna(subset=['fecha_registro'])

    # Validación de formato de email
    mask_email_valido = df['email'].str.match(EMAIL_REGEX.pattern)
    rechazados_email = int((~mask_email_valido).sum())
    if rechazados_email:
        logging.warning(f"{rechazados_email} email(s) con formato inválido descartados.")
    df = df[mask_email_valido]

    filas_procesadas = len(df)
    filas_rechazadas = total_inicial - filas_procesadas
    logging.info(f"Calidad de datos: {filas_procesadas} válidas, {filas_rechazadas} rechazadas.")
    
    return df, filas_procesadas, filas_rechazadas

def transformar_datos(df, df_enrich):
    """Enriquece el DataFrame y aplica transformaciones derivadas."""
    logging.info("Aplicando transformaciones y enriquecimiento...")

    # Join con datos de enriquecimiento (left: conserva usuarios sin match)
    df = df.merge(df_enrich, on='email', how='left')

    # Normalizar campos opcionales provenientes del JSON
    for col in ('pais', 'ciudad'):
        if col in df.columns:
            df[col] = df[col].str.strip().str.title()

    # Columna derivada: categoría por antigüedad del registro
    hoy = date.today()
    dias = df['fecha_registro'].apply(lambda f: (hoy - f).days)
    df['categoria_usuario'] = dias.apply(
        lambda d: 'NUEVO' if d < 365 else ('ACTIVO' if d < 730 else 'VETERANO')
    )

    logging.info("Transformaciones aplicadas.")
    return df

def cargar_datos(df, engine):
    """Carga los datos limpios a PostgreSQL con manejo de conflictos (upsert)."""
    logging.info("Iniciando carga de datos en PostgreSQL...")

    tabla = Table('usuarios_verificados', MetaData(), autoload_with=engine)
    registros = df.to_dict(orient='records')

    stmt = pg_insert(tabla).values(registros)
    stmt = stmt.on_conflict_do_update(
        index_elements=['email'],
        set_={
            'nombre': stmt.excluded.nombre,
            'fecha_registro': stmt.excluded.fecha_registro,
            'pais': stmt.excluded.pais,
            'ciudad': stmt.excluded.ciudad,
            'categoria_usuario': stmt.excluded.categoria_usuario,
        }
    )

    with engine.begin() as conn:
        result = conn.execute(stmt)
    logging.info(f"Carga exitosa: {result.rowcount} filas insertadas/actualizadas.")

def ejecutar_pipeline():
    """Orquestador principal del pipeline."""
    start_time = datetime.now()
    estado = 'EXITO'
    error_msg = None
    procesadas = 0
    rechazadas = 0

    try:
        engine = create_engine(f'postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}')
    except Exception as e:
        logging.error(f"No se pudo crear el motor de base de datos: {e}")
        return

    try:
        df_raw = extraer_datos()
        df_enrich = extraer_enriquecimiento()
        df_clean, procesadas, rechazadas = aplicar_calidad_datos(df_raw)

        if not df_clean.empty:
            df_final = transformar_datos(df_clean, df_enrich)
            cargar_datos(df_final, engine)
        else:
            logging.warning("No hay datos válidos para cargar después de la limpieza.")

    except Exception as e:
        estado = 'ERROR'
        error_msg = str(e)
        logging.error(f"El pipeline falló: {e}")

    finally:
        registrar_log_db(engine, estado, procesadas, rechazadas, error_msg, start_time)

if __name__ == "__main__":
    ejecutar_pipeline()
