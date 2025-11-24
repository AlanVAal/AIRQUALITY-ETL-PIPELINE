#!/bin/bash

echo "🚀 Configurando proyecto Air Quality ETL Pipeline"
echo "=================================================="

# Colores para output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Verificar Docker
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker no está instalado${NC}"
    echo "Por favor instala Docker: https://docs.docker.com/get-docker/"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}❌ Docker Compose no está instalado${NC}"
    echo "Por favor instala Docker Compose"
    exit 1
fi

echo -e "${GREEN}✓ Docker está instalado${NC}"

# Crear estructura de carpetas
echo ""
echo "📁 Creando estructura de carpetas..."
mkdir -p data/raw data/processed logs dags plugins scripts dashboard
echo -e "${GREEN}✓ Carpetas creadas${NC}"

# Configurar .env
echo ""
echo "⚙️  Configurando variables de entorno..."
if [ ! -f .env ]; then
    echo "AIRFLOW_UID=$(id -u)" > .env
    cat >> .env << EOF
AIRFLOW_GID=0
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow
_PIP_ADDITIONAL_REQUIREMENTS=pandas numpy sqlalchemy psycopg2-binary openpyxl pyarrow plotly
EOF
    echo -e "${GREEN}✓ Archivo .env creado${NC}"
else
    echo -e "${YELLOW}⚠ Archivo .env ya existe${NC}"
fi

# Verificar CSV
echo ""
echo "📊 Verificando datos..."
if [ ! -f data/raw/air_quality.csv ]; then
    echo -e "${YELLOW}⚠ No se encontró el archivo air_quality.csv${NC}"
    echo "Por favor copia tu archivo CSV a: data/raw/air_quality.csv"
    echo ""
    read -p "¿Deseas continuar sin el CSV? (s/n): " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Ss]$ ]]; then
        exit 1
    fi
else
    echo -e "${GREEN}✓ Archivo CSV encontrado${NC}"
fi

# Iniciar servicios
echo ""
echo "🐳 Iniciando servicios Docker..."
docker-compose up -d

# Esperar a que los servicios estén listos
echo ""
echo "⏳ Esperando a que los servicios inicien (esto puede tomar 1-2 minutos)..."
sleep 60

# Verificar servicios
echo ""
echo "🔍 Verificando servicios..."
docker-compose ps

echo ""
echo "=================================================="
echo -e "${GREEN}✅ Configuración completada!${NC}"
echo "=================================================="
echo ""
echo "📋 Próximos pasos:"
echo ""
echo "1. Acceder a Airflow UI:"
echo "   URL: http://localhost:8080"
echo "   Usuario: airflow"
echo "   Contraseña: airflow"
echo ""
echo "2. Activar el DAG 'air_quality_etl' en la interfaz"
echo ""
echo "3. Ejecutar el pipeline haciendo click en el botón ▶️"
echo ""
echo "4. Una vez completado, generar el dashboard:"
echo "   cd dashboard"
echo "   pip install -r requirements.txt"
echo "   python air_quality_dashboard.py"
echo ""
echo "=================================================="
echo ""
echo "Para ver logs: docker-compose logs -f"
echo "Para detener: docker-compose down"
echo "Para reiniciar: docker-compose restart"
echo ""