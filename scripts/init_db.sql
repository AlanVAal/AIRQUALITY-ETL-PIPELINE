-- Script de inicialización de base de datos PostgreSQL
-- Crea tablas adicionales si son necesarias

-- Extensión para UUID
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Tabla de metadatos de ejecución
CREATE TABLE IF NOT EXISTS etl_execution_log (
    id SERIAL PRIMARY KEY,
    execution_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dag_id VARCHAR(255),
    task_id VARCHAR(255),
    status VARCHAR(50),
    records_processed INTEGER,
    execution_time_seconds FLOAT,
    error_message TEXT
);

-- Índices para mejorar rendimiento
CREATE INDEX IF NOT EXISTS idx_execution_date ON etl_execution_log(execution_date);
CREATE INDEX IF NOT EXISTS idx_dag_id ON etl_execution_log(dag_id);

-- Tabla para almacenar alertas de calidad del aire
CREATE TABLE IF NOT EXISTS air_quality_alerts (
    id SERIAL PRIMARY KEY,
    alert_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    station_id VARCHAR(50),
    pollutant VARCHAR(50),
    value FLOAT,
    aqi FLOAT,
    alert_level VARCHAR(50),
    message TEXT
);

CREATE INDEX IF NOT EXISTS idx_alert_date ON air_quality_alerts(alert_date);
CREATE INDEX IF NOT EXISTS idx_station_alert ON air_quality_alerts(station_id);

-- La vista se creará después de que el DAG cargue los datos
-- CREATE OR REPLACE VIEW air_quality_summary AS
-- SELECT 
--     station_id,
--     COUNT(*) as total_measurements,
--     AVG(aqi_max) as avg_aqi,
--     MAX(aqi_max) as max_aqi,
--     MIN(aqi_max) as min_aqi
-- FROM air_quality_cleaned
-- GROUP BY station_id;

COMMENT ON TABLE etl_execution_log IS 'Registro de ejecuciones del pipeline ETL';
COMMENT ON TABLE air_quality_alerts IS 'Alertas generadas cuando la calidad del aire supera umbrales';