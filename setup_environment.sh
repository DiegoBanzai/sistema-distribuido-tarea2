#!/bin/bash

echo "VERIFICACION COMPLETA DEL ENTORNO"
echo "====================================="

# Verificar comandos basicos
check_command() {
    if command -v $1 &> /dev/null; then
        echo "$1 encontrado"
        return 0
    else
        echo "$1 NO encontrado"
        return 1
    fi
}

echo ""
echo "1. VERIFICANDO DEPENDENCIAS DEL SISTEMA:"
check_command docker

# Verificar docker-compose (puede ser un plugin de docker)
if docker compose version &> /dev/null; then
    echo "docker compose encontrado (plugin)"
    DOCKER_COMPOSE_CMD="docker compose"
elif command -v docker-compose &> /dev/null; then
    echo "docker-compose encontrado (binario standalone)"
    DOCKER_COMPOSE_CMD="docker-compose"
else
    echo "docker-compose NO encontrado"
    echo "Instalando docker-compose..."
    sudo apt update
    sudo apt install -y docker-compose-plugin
    if docker compose version &> /dev/null; then
        echo "docker compose instalado correctamente"
        DOCKER_COMPOSE_CMD="docker compose"
    else
        echo "No se pudo instalar docker-compose"
        exit 1
    fi
fi

check_command python3

# Verificar Python version
PYTHON_VERSION=$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
echo "   Python version: $PYTHON_VERSION"

echo ""
echo "2. VERIFICANDO ESTRUCTURA DE ARCHIVOS:"

check_file() {
    if [ -f "$1" ]; then
        echo "$1"
    else
        echo "$1 (FALTANTE)"
    fi
}

check_file "data/yahoo_answers_final.csv"
check_file "docker-compose.yml"
check_file "requirements.txt"
check_file "docker/kafka/init-topics.sh"
check_file "config/config.py"

echo ""
echo "3. CONFIGURANDO ENTORNO PYTHON:"

if [ ! -d "venv" ]; then
    echo "Creando entorno virtual..."
    python3 -m venv venv
fi

echo "Entorno virtual listo"

source venv/bin/activate

echo "Instalando dependencias Python..."
if pip install -r requirements.txt; then
    echo "Dependencias instaladas correctamente"
else
    echo "Error instalando dependencias"
    exit 1
fi

echo ""
echo "4. VERIFICANDO ESTRUCTURA DE DIRECTORIOS:"
mkdir -p logs
find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true

echo "CONFIGURACION COMPLETADA!"
echo ""
echo "PROXIMOS PASOS:"
echo "1. Levantar infraestructura: $DOCKER_COMPOSE_CMD up -d"
echo "2. Inicializar topics: ./docker/kafka/init-topics.sh"
echo "3. Verificar servicios:"
echo "   - Kafka UI: http://localhost:8080"
echo "   - Flink UI: http://localhost:8081"
echo ""
echo "Estructura final:"
# Alternativa a tree si no esta instalado
if command -v tree &> /dev/null; then
    tree -I 'venv|__pycache__' -a
else
    echo "Usando ls -la como alternativa a tree:"
    ls -la
    echo ""
    echo "Estructura de directorios:"
    find . -type d -not -path "./venv*" -not -path "*/__pycache__" | sort
fi

# Guardar el comando de docker-compose para uso futuro
echo "DOCKER_COMPOSE_CMD=\"$DOCKER_COMPOSE_CMD\"" > docker_command.sh
chmod +x docker_command.sh
