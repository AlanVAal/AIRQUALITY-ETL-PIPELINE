"""
Air Quality ETL Pipeline
Analiza datos de calidad del aire para identificar patrones de contaminación
y generar insights para mejorar políticas ambientales urbanas.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import logging
import os
import gc

# Configuración - ACTUALIZADA con tu ruta
RAW_DATA_PATH = '/opt/airflow/data/raw/air_quality.csv'
PROCESSED_DATA_PATH = '/opt/airflow/data/processed/air_quality_cleaned.csv'
PARQUET_PATH = '/opt/airflow/data/processed/air_quality_cleaned.parquet'
DASHBOARD_PATH = 'C:/Users/valbu/OneDrive/Escritorio/airquality-etl-pipeline/dashboard/dashboard_calidad_aire.html'  # NUEVA RUTA
DB_CONN = 'postgresql+psycopg2://airflow:airflow@postgres:5432/airflow'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}

def cleanup_previous_runs(**context):
    """
    Limpia archivos de ejecuciones anteriores para evitar conflictos
    """
    try:
        logging.info("Limpiando archivos de ejecuciones anteriores")
        
        files_to_clean = [
            PROCESSED_DATA_PATH,
            PARQUET_PATH,
            '/opt/airflow/data/processed/daily_aggregates.csv',
            '/opt/airflow/data/processed/monthly_aggregates.csv',
            DASHBOARD_PATH  # ACTUALIZADO
        ]
        
        for file_path in files_to_clean:
            if os.path.exists(file_path):
                os.remove(file_path)
                logging.info(f"✓ Archivo eliminado: {file_path}")
        
        # Crear directorios si no existen
        os.makedirs('/opt/airflow/data/processed/', exist_ok=True)
        os.makedirs(os.path.dirname(DASHBOARD_PATH), exist_ok=True)  # Crear directorio del dashboard
        
        return "Limpieza completada exitosamente"
    
    except Exception as e:
        logging.warning(f"Advertencia en limpieza: {str(e)}")
        return "Limpieza completada con advertencias"

def extract_data(**context):
    """
    Extrae datos del archivo CSV con validación mejorada
    """
    try:
        logging.info(f"Iniciando extracción de datos desde {RAW_DATA_PATH}")
        
        # Verificar que el archivo existe
        if not os.path.exists(RAW_DATA_PATH):
            raise FileNotFoundError(f"No se encontró el archivo: {RAW_DATA_PATH}")
        
        # Leer solo las primeras filas para validación
        df_sample = pd.read_csv(RAW_DATA_PATH, nrows=5)
        logging.info(f"Estructura del CSV: {len(df_sample.columns)} columnas")
        logging.info(f"Columnas: {list(df_sample.columns)}")
        
        # Contar total de registros
        chunk_count = 0
        total_rows = 0
        for chunk in pd.read_csv(RAW_DATA_PATH, chunksize=10000):
            total_rows += len(chunk)
            chunk_count += 1
        
        logging.info(f"✓ Datos extraídos exitosamente: {total_rows} registros, {chunk_count} chunks")
        logging.info(f"✓ Columnas detectadas: {list(df_sample.columns)}")
        
        # Guardar información para la siguiente tarea
        context['ti'].xcom_push(key='total_rows', value=total_rows)
        context['ti'].xcom_push(key='column_count', value=len(df_sample.columns))
        
        return f"Extracción completada: {total_rows} registros"
    
    except Exception as e:
        logging.error(f"Error en extracción: {str(e)}")
        raise

def transform_data(**context):
    """
    Limpia y transforma los datos optimizado para tu estructura CSV
    """
    try:
        logging.info("Iniciando transformación de datos")
        
        # Obtener métricas de extracción
        total_rows = context['ti'].xcom_pull(key='total_rows', task_ids='extract_data')
        logging.info(f"Procesando {total_rows} registros totales")
        
        # Columnas específicas de tu CSV
        numeric_columns = ['PM2.5', 'PM10', 'NOx', 'O3', 'CO', 'HR', 'NO', 'NO2', 'TMP', 
                          'BEN', 'CH4', 'CN', 'CO2', 'H2S', 'HCNM', 'HRI', 'IUV', 'PB', 
                          'PP', 'RS', 'TMPI', 'UVA', 'XIL', 'HCT', 'PST', 'lat', 'lon', 'altitude',
                          'municipio_code', 'state_code', 'year_started', 'year', 'month', 'day', 'hour']
        
        # Columnas problemáticas que necesitan manejo especial
        problematic_columns = ['zip', 'colonia', 'street', 'network_name', 'station_code']
        
        # Procesar en chunks
        chunk_size = 30000
        processed_chunks = []
        chunks_processed = 0
        
        for chunk in pd.read_csv(RAW_DATA_PATH, chunksize=chunk_size, low_memory=False):
            chunks_processed += 1
            logging.info(f"Procesando chunk {chunks_processed}: {len(chunk)} registros")
            
            # Crear copia para procesamiento
            chunk_processed = chunk.copy()
            
            # 1. Manejar columnas problemáticas primero
            for col in problematic_columns:
                if col in chunk_processed.columns:
                    # Convertir a string y limpiar
                    chunk_processed[col] = chunk_processed[col].astype(str)
                    # Remover .0 de los números convertidos a string
                    chunk_processed[col] = chunk_processed[col].str.replace(r'\.0$', '', regex=True)
                    # Reemplazar 'nan' con None
                    chunk_processed[col] = chunk_processed[col].replace('nan', None)
            
            # 2. Conversión de tipos básicos
            chunk_processed['datetime'] = pd.to_datetime(chunk_processed['datetime'], errors='coerce')
            chunk_processed['station_id'] = chunk_processed['station_id'].astype(str)
            chunk_processed['station_name'] = chunk_processed['station_name'].astype(str)
            
            # 3. Eliminar registros sin fecha válida
            initial_size = len(chunk_processed)
            chunk_processed = chunk_processed.dropna(subset=['datetime'])
            if initial_size != len(chunk_processed):
                logging.info(f"Removidos {initial_size - len(chunk_processed)} registros sin fecha válida")
            
            # 4. Convertir columnas numéricas
            for col in numeric_columns:
                if col in chunk_processed.columns:
                    non_null_before = chunk_processed[col].notna().sum()
                    chunk_processed[col] = pd.to_numeric(chunk_processed[col], errors='coerce')
                    non_null_after = chunk_processed[col].notna().sum()
                    
                    if non_null_before != non_null_after:
                        logging.info(f"Conversión numérica: {col} - {non_null_before - non_null_after} valores convertidos a NaN")
            
            # 5. Remover duplicados dentro del chunk
            initial_chunk_size = len(chunk_processed)
            chunk_processed = chunk_processed.drop_duplicates(subset=['datetime', 'station_id'])
            duplicates_removed = initial_chunk_size - len(chunk_processed)
            
            if duplicates_removed > 0:
                logging.info(f"Removidos {duplicates_removed} duplicados del chunk {chunks_processed}")
            
            processed_chunks.append(chunk_processed)
            
            # Liberar memoria cada 5 chunks
            if chunks_processed % 5 == 0:
                logging.info(f"Procesados {chunks_processed} chunks, liberando memoria...")
                gc.collect()
        
        # Combinar todos los chunks
        logging.info("Combinando todos los chunks procesados...")
        if not processed_chunks:
            raise Exception("No se procesaron datos válidos - lista de chunks vacía")
            
        df_final = pd.concat(processed_chunks, ignore_index=True)
        
        # Remover duplicados globales (entre chunks)
        initial_final_size = len(df_final)
        df_final = df_final.drop_duplicates(subset=['datetime', 'station_id'])
        global_duplicates = initial_final_size - len(df_final)
        
        logging.info(f"✓ Duplicados globales removidos: {global_duplicates}")
        logging.info(f"✓ Total final de registros: {len(df_final)}")
        
        # Ordenar por fecha
        df_final = df_final.sort_values('datetime')
        
        # Guardar datos procesados como CSV primero
        logging.info("Guardando datos como CSV...")
        df_final.to_csv(PROCESSED_DATA_PATH, index=False)
        
        # Para Parquet, asegurarnos de que todas las columnas problemáticas estén limpias
        logging.info("Preparando datos para Parquet...")
        df_parquet = df_final.copy()
        
        # Limpiar columnas específicas para Parquet
        for col in ['zip', 'colonia', 'street', 'network_name', 'station_code']:
            if col in df_parquet.columns:
                df_parquet[col] = df_parquet[col].astype(str)
                df_parquet[col] = df_parquet[col].replace('nan', None)
                # Para zip, intentar convertir a numérico si es posible
                if col == 'zip':
                    df_parquet[col] = pd.to_numeric(df_parquet[col], errors='coerce')
                    df_parquet[col] = df_parquet[col].fillna(0).astype(int)
                    df_parquet[col] = df_parquet[col].replace(0, None)
        
        # Guardar como Parquet
        logging.info("Guardando datos como Parquet...")
        df_parquet.to_parquet(PARQUET_PATH, index=False, compression='snappy')
        
        # Estadísticas finales
        stations_count = df_final['station_id'].nunique()
        date_range = f"{df_final['datetime'].min()} a {df_final['datetime'].max()}"
        
        # Guardar métricas
        context['ti'].xcom_push(key='cleaned_rows', value=len(df_final))
        context['ti'].xcom_push(key='stations_count', value=stations_count)
        context['ti'].xcom_push(key='date_range', value=date_range)
        context['ti'].xcom_push(key='global_duplicates', value=global_duplicates)
        
        # Liberar memoria
        del df_parquet, processed_chunks
        gc.collect()
        
        logging.info("✓ Transformación completada exitosamente")
        
        # RETURN CORREGIDO - usar variables que definitivamente existen
        result_message = f"Transformación completada: {len(df_final)} registros, {stations_count} estaciones"
        
        # Liberar df_final después de usarlo
        final_rows = len(df_final)
        del df_final
        gc.collect()
        
        return result_message
            
    except Exception as e:
        logging.error(f"Error en transformación: {str(e)}")
        import traceback
        logging.error(traceback.format_exc())
        raise

def create_aggregations(**context):
    """
    Crea agregaciones específicas para tu estructura de datos
    """
    try:
        logging.info("Creando agregaciones")
        
        # Verificar que el archivo procesado existe
        if not os.path.exists(PROCESSED_DATA_PATH):
            raise FileNotFoundError(f"Archivo procesado no encontrado: {PROCESSED_DATA_PATH}")
        
        # Leer datos procesados con manejo de tipos mixtos
        df = pd.read_csv(PROCESSED_DATA_PATH, low_memory=False)
        df['datetime'] = pd.to_datetime(df['datetime'])
        
        logging.info(f"Datos cargados para agregaciones: {len(df)} registros")
        
        # Columnas para agregación (solo las que existen)
        pollution_columns = ['PM2.5', 'PM10', 'NOx', 'O3', 'CO', 'NO', 'NO2']
        available_columns = [col for col in pollution_columns if col in df.columns]
        
        logging.info(f"Columnas disponibles para agregación: {available_columns}")
        
        if not available_columns:
            logging.warning("No hay columnas de contaminación disponibles para agregación")
            return "Agregaciones omitidas - no hay datos de contaminación"
        
        # Crear agregación diaria
        agg_dict = {col: 'mean' for col in available_columns}
        
        # Agrupar y resetear índice correctamente
        daily_agg = df.groupby([df['datetime'].dt.date, 'station_id', 'station_name']).agg(agg_dict)
        daily_agg = daily_agg.reset_index()
        
        # Renombrar columnas correctamente
        daily_agg.columns = ['date', 'station_id', 'station_name'] + [f'avg_{col}' for col in available_columns]
        
        # Añadir conteo de registros por grupo
        record_counts = df.groupby([df['datetime'].dt.date, 'station_id']).size().reset_index(name='record_count')
        daily_agg = daily_agg.merge(record_counts, left_on=['date', 'station_id'], right_on=['datetime', 'station_id'])
        daily_agg = daily_agg.drop('datetime', axis=1)
        
        daily_path = '/opt/airflow/data/processed/daily_aggregates.csv'
        daily_agg.to_csv(daily_path, index=False)
        logging.info(f"✓ Agregación diaria guardada: {len(daily_agg)} registros")
        
        # Agregación mensual por estación
        df['year_month'] = df['datetime'].dt.to_period('M')
        monthly_agg = df.groupby(['year_month', 'station_id', 'station_name']).agg(agg_dict)
        monthly_agg = monthly_agg.reset_index()
        monthly_agg.columns = ['year_month', 'station_id', 'station_name'] + [f'avg_{col}' for col in available_columns]
        
        # Añadir conteo de registros para mensual
        monthly_counts = df.groupby(['year_month', 'station_id']).size().reset_index(name='record_count')
        monthly_agg = monthly_agg.merge(monthly_counts, on=['year_month', 'station_id'])
        
        monthly_path = '/opt/airflow/data/processed/monthly_aggregates.csv'
        monthly_agg.to_csv(monthly_path, index=False)
        logging.info(f"✓ Agregación mensual guardada: {len(monthly_agg)} registros")
        
        # Estadísticas generales - CORREGIDO: Convertir Timestamps a strings
        stats = {
            'total_stations': df['station_id'].nunique(),
            'date_range_start': str(df['datetime'].min()),  # Convertir a string
            'date_range_end': str(df['datetime'].max()),    # Convertir a string
            'total_records': len(df),
            'aggregation_columns': available_columns,
            'daily_aggregates_count': len(daily_agg),
            'monthly_aggregates_count': len(monthly_agg)
        }
        
        context['ti'].xcom_push(key='aggregation_stats', value=stats)
        
        return f"Agregaciones creadas: {len(available_columns)} métricas, {len(daily_agg)} registros diarios"
    
    except Exception as e:
        logging.error(f"Error creando agregaciones: {str(e)}")
        import traceback
        logging.error(traceback.format_exc())
        raise

def load_to_database(**context):
    """
    Carga los datos procesados a PostgreSQL
    """
    try:
        logging.info("Cargando datos a PostgreSQL")
        
        engine = create_engine(DB_CONN)
        
        # Cargar datos principales
        df = pd.read_csv(PROCESSED_DATA_PATH)
        
        # Cargar tabla principal
        df.to_sql('air_quality_cleaned', engine, if_exists='replace', 
                 index=False, chunksize=1000, method='multi')
        logging.info(f"✓ Datos principales cargados: {len(df)} registros")
        
        # Cargar agregaciones si existen
        try:
            daily_agg = pd.read_csv('/opt/airflow/data/processed/daily_aggregates.csv')
            daily_agg.to_sql('air_quality_daily', engine, if_exists='replace', 
                            index=False, chunksize=1000, method='multi')
            logging.info(f"✓ Agregación diaria cargada: {len(daily_agg)} registros")
        except FileNotFoundError:
            logging.warning("No se encontró archivo de agregación diaria")
        
        try:
            monthly_agg = pd.read_csv('/opt/airflow/data/processed/monthly_aggregates.csv')
            monthly_agg.to_sql('air_quality_monthly', engine, if_exists='replace', 
                              index=False, chunksize=1000, method='multi')
            logging.info(f"✓ Agregación mensual cargada: {len(monthly_agg)} registros")
        except FileNotFoundError:
            logging.warning("No se encontró archivo de agregación mensual")
        
        # Crear tabla de metadatos de estaciones
        stations_metadata = df[['station_id', 'station_name', 'station_code', 
                               'lat', 'lon', 'altitude', 'municipio_code', 
                               'state_code', 'network_name', 'street', 
                               'colonia', 'zip', 'year_started']].drop_duplicates()
        
        stations_metadata.to_sql('stations_metadata', engine, if_exists='replace', 
                                index=False, chunksize=1000, method='multi')
        logging.info(f"✓ Metadatos de estaciones cargados: {len(stations_metadata)} estaciones")
        
        logging.info("✓ Todos los datos cargados exitosamente a PostgreSQL")
        
        return "Carga a base de datos completada"
    
    except Exception as e:
        logging.error(f"Error cargando a base de datos: {str(e)}")
        raise

def validate_pipeline(**context):
    """
    Valida que el pipeline se ejecutó correctamente
    """
    try:
        logging.info("Validando pipeline")
        
        # Verificar archivos de salida
        required_files = [PROCESSED_DATA_PATH, PARQUET_PATH]
        for file_path in required_files:
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Archivo requerido no encontrado: {file_path}")
        
        # Verificar datos
        df = pd.read_csv(PROCESSED_DATA_PATH)
        assert len(df) > 0, "No hay datos procesados"
        
        # Verificar columnas clave
        required_cols = ['datetime', 'station_id', 'station_name']
        for col in required_cols:
            assert col in df.columns, f"Columna faltante: {col}"
        
        # Obtener métricas
        cleaned_rows = context['ti'].xcom_pull(key='cleaned_rows', task_ids='transform_data')
        stations_count = context['ti'].xcom_pull(key='stations_count', task_ids='transform_data')
        date_range = context['ti'].xcom_pull(key='date_range', task_ids='transform_data')
        
        # Estadísticas finales
        logging.info("✓ Pipeline validado exitosamente")
        logging.info(f"✓ Total de registros procesados: {cleaned_rows}")
        logging.info(f"✓ Estaciones monitoreadas: {stations_count}")
        logging.info(f"✓ Rango de fechas: {date_range}")
        logging.info(f"✓ Columnas en dataset final: {len(df.columns)}")
        logging.info(f"✓ Estaciones únicas: {df['station_id'].nunique()}")
        
        return "Validación completada exitosamente"
    
    except Exception as e:
        logging.error(f"Error en validación: {str(e)}")
        raise

def generate_dashboard(**context):
    """
    Genera dashboard HTML con visualizaciones - ACTUALIZADO con nueva ruta
    """
    try:
        logging.info("Generando dashboard HTML")
        
        import plotly.graph_objects as go
        from plotly.subplots import make_subplots
        import plotly.express as px
        
        # Cargar datos procesados
        df = pd.read_csv(PROCESSED_DATA_PATH, low_memory=False)
        df['datetime'] = pd.to_datetime(df['datetime'])
        
        logging.info(f"Datos cargados para dashboard: {len(df)} registros")
        
        # KPIs principales
        latest_data = df.sort_values('datetime').groupby('station_id').last().reset_index()
        kpis = {
            'total_stations': df['station_id'].nunique(),
            'pm25_avg': latest_data['PM2.5'].mean() if 'PM2.5' in latest_data.columns else 0,
            'pm10_avg': latest_data['PM10'].mean() if 'PM10' in latest_data.columns else 0,
            'o3_avg': latest_data['O3'].mean() if 'O3' in latest_data.columns else 0,
            'latest_date': df['datetime'].max(),
            'total_records': len(df)
        }
        
        # 1. Mapa de estaciones
        stations_map = df[['station_id', 'station_name', 'lat', 'lon', 'PM2.5', 'PM10']].drop_duplicates('station_id').dropna(subset=['lat', 'lon'])
        
        if len(stations_map) > 0:
            # Categorizar por nivel de PM2.5
            def categorize_pm25(pm25):
                if pd.isna(pm25):
                    return 'Sin datos'
                if pm25 <= 12:
                    return 'Buena (0-12)'
                elif pm25 <= 35.4:
                    return 'Moderada (12.1-35.4)'
                elif pm25 <= 55.4:
                    return 'No Saludable (35.5-55.4)'
                else:
                    return 'Muy No Saludable (>55.4)'
            
            stations_map['categoria'] = stations_map['PM2.5'].apply(categorize_pm25)
            color_map = {
                'Buena (0-12)': '#22c55e',
                'Moderada (12.1-35.4)': '#eab308',
                'No Saludable (35.5-55.4)': '#f97316',
                'Muy No Saludable (>55.4)': '#ef4444',
                'Sin datos': '#6b7280'
            }
            
            fig_map = px.scatter_mapbox(
                stations_map,
                lat="lat",
                lon="lon",
                hover_name="station_name",
                hover_data={"PM2.5": True, "PM10": True, "lat": False, "lon": False},
                color="categoria",
                color_discrete_map=color_map,
                zoom=4,
                height=600,
                title="Mapa de Estaciones de Calidad del Aire"
            )
            fig_map.update_layout(mapbox_style="open-street-map")
        else:
            # Figura vacía si no hay datos de ubicación
            fig_map = go.Figure()
            fig_map.update_layout(
                title="Mapa de Estaciones - No hay datos de ubicación",
                height=600
            )
        
        # 2. Timeline de últimos 30 días (si hay datos suficientes)
        max_date = df['datetime'].max()
        min_date = max_date - timedelta(days=30)
        df_recent = df[df['datetime'] >= min_date]
        
        if len(df_recent) > 0:
            # Agregación diaria
            daily_avg = df_recent.groupby(df_recent['datetime'].dt.date).agg({
                'PM2.5': 'mean',
                'PM10': 'mean',
                'O3': 'mean'
            }).reset_index()
            
            fig_timeline = make_subplots(
                rows=3, cols=1,
                subplot_titles=('PM2.5 (µg/m³)', 'PM10 (µg/m³)', 'O3 (ppm)'),
                vertical_spacing=0.08
            )
            
            if 'PM2.5' in daily_avg.columns:
                fig_timeline.add_trace(
                    go.Scatter(x=daily_avg['datetime'], y=daily_avg['PM2.5'], 
                              name='PM2.5', line=dict(color='#ef4444')),
                    row=1, col=1
                )
            
            if 'PM10' in daily_avg.columns:
                fig_timeline.add_trace(
                    go.Scatter(x=daily_avg['datetime'], y=daily_avg['PM10'], 
                              name='PM10', line=dict(color='#f97316')),
                    row=2, col=1
                )
            
            if 'O3' in daily_avg.columns:
                fig_timeline.add_trace(
                    go.Scatter(x=daily_avg['datetime'], y=daily_avg['O3'], 
                              name='O3', line=dict(color='#3b82f6')),
                    row=3, col=1
                )
            
            fig_timeline.update_layout(height=600, title_text="Evolución de Contaminantes - Últimos 30 Días", showlegend=False)
        else:
            fig_timeline = go.Figure()
            fig_timeline.update_layout(
                title="Timeline - No hay datos recientes",
                height=400
            )
        
        # 3. Distribución de estaciones por categoría de calidad
        if 'categoria' in stations_map.columns:
            category_counts = stations_map['categoria'].value_counts()
            fig_pie = px.pie(
                values=category_counts.values,
                names=category_counts.index,
                title="Distribución de Estaciones por Calidad del Aire (PM2.5)",
                color=category_counts.index,
                color_discrete_map=color_map
            )
        else:
            fig_pie = go.Figure()
            fig_pie.update_layout(
                title="Distribución - No hay datos de categorización",
                height=400
            )
        
        # Crear HTML del dashboard
        html_content = f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>Dashboard Calidad del Aire - México</title>
    <script src="https://cdn.plot.ly/plotly-latest.min.js"></script>
    <style>
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            margin: 0;
            padding: 20px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
        }}
        .container {{
            max-width: 1400px;
            margin: 0 auto;
            background: white;
            border-radius: 15px;
            padding: 30px;
            box-shadow: 0 10px 30px rgba(0,0,0,0.2);
        }}
        .header {{
            text-align: center;
            margin-bottom: 30px;
            padding-bottom: 20px;
            border-bottom: 2px solid #e5e7eb;
        }}
        .header h1 {{
            color: #1f2937;
            margin: 0;
            font-size: 2.5em;
        }}
        .header .subtitle {{
            color: #6b7280;
            font-size: 1.2em;
            margin-top: 10px;
        }}
        .stats {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 20px;
            margin-bottom: 40px;
        }}
        .stat-card {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            padding: 25px;
            border-radius: 12px;
            color: white;
            text-align: center;
            box-shadow: 0 4px 15px rgba(0,0,0,0.1);
            transition: transform 0.3s ease;
        }}
        .stat-card:hover {{
            transform: translateY(-5px);
        }}
        .stat-value {{
            font-size: 2.5em;
            font-weight: bold;
            margin: 10px 0;
        }}
        .stat-label {{
            font-size: 0.9em;
            opacity: 0.9;
        }}
        .chart {{
            margin-bottom: 40px;
            background: white;
            padding: 20px;
            border-radius: 12px;
            box-shadow: 0 4px 15px rgba(0,0,0,0.1);
        }}
        .chart-title {{
            font-size: 1.5em;
            color: #1f2937;
            margin-bottom: 20px;
            text-align: center;
        }}
        .footer {{
            text-align: center;
            margin-top: 40px;
            padding-top: 20px;
            border-top: 1px solid #e5e7eb;
            color: #6b7280;
        }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🌍 Dashboard de Calidad del Aire</h1>
            <div class="subtitle">Monitoreo en tiempo real - Datos históricos procesados</div>
        </div>
        
        <div class="stats">
            <div class="stat-card">
                <div class="stat-label">Estaciones Activas</div>
                <div class="stat-value">{kpis['total_stations']}</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">PM2.5 Promedio</div>
                <div class="stat-value">{kpis['pm25_avg']:.1f}</div>
                <div class="stat-label">µg/m³</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">PM10 Promedio</div>
                <div class="stat-value">{kpis['pm10_avg']:.1f}</div>
                <div class="stat-label">µg/m³</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Total Registros</div>
                <div class="stat-value">{kpis['total_records']:,}</div>
            </div>
        </div>
        
        <div class="chart">
            <div class="chart-title">📍 Mapa de Estaciones de Monitoreo</div>
            <div id="map"></div>
        </div>
        
        <div class="chart">
            <div class="chart-title">📈 Evolución de Contaminantes</div>
            <div id="timeline"></div>
        </div>
        
        <div class="chart">
            <div class="chart-title">📊 Distribución de Calidad del Aire</div>
            <div id="pie"></div>
        </div>
        
        <div class="footer">
            <p>Última actualización: {kpis['latest_date']} | Pipeline ETL Airflow</p>
        </div>
    </div>
    
    <script>
        {fig_map.to_html(div_id='map', include_plotlyjs=False)}
        {fig_timeline.to_html(div_id='timeline', include_plotlyjs=False)}
        {fig_pie.to_html(div_id='pie', include_plotlyjs=False)}
    </script>
</body>
</html>
"""
        
        # Guardar HTML en la NUEVA ubicación
        output_path = DASHBOARD_PATH
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        logging.info(f"✓ Dashboard generado exitosamente: {output_path}")
        
        return "Dashboard generado exitosamente"
    
    except Exception as e:
        logging.error(f"Error generando dashboard: {str(e)}")
        raise

# Definir el DAG
with DAG(
    'air_quality_etl',
    default_args=default_args,
    description='ETL pipeline para análisis de calidad del aire en México',
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'air-quality', 'environmental', 'mexico'],
    max_active_runs=1
) as dag:
    
    # Tareas del pipeline
    start_pipeline = DummyOperator(task_id='start_pipeline')
    
    cleanup_task = PythonOperator(
        task_id='cleanup_previous_runs',
        python_callable=cleanup_previous_runs,
        provide_context=True,
    )
    
    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract_data,
        provide_context=True,
    )
    
    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data,
        provide_context=True,
    )
    
    aggregate_task = PythonOperator(
        task_id='create_aggregations',
        python_callable=create_aggregations,
        provide_context=True,
    )
    
    load_task = PythonOperator(
        task_id='load_to_database',
        python_callable=load_to_database,
        provide_context=True,
    )
    
    validate_task = PythonOperator(
        task_id='validate_pipeline',
        python_callable=validate_pipeline,
        provide_context=True,
    )
    
    generate_dashboard_task = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard,
        provide_context=True,
    )
    
    end_pipeline = DummyOperator(task_id='end_pipeline')
    
    # Definir dependencias
    start_pipeline >> cleanup_task >> extract_task >> transform_task
    transform_task >> aggregate_task >> load_task >> validate_task
    validate_task >> generate_dashboard_task >> end_pipeline