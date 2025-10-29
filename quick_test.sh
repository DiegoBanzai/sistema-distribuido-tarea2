#!/bin/bash

echo "VERIFICACION RAPIDA DEL SISTEMA"
echo "=================================="

echo "1. Servicios Docker:"
docker-compose ps 2>/dev/null || docker compose ps

echo ""
echo "2. Topics Kafka:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep -v "^_"

echo ""
echo "3. Base de datos:"
if [ -f "data/responses.db" ]; then
    count=$(sqlite3 data/responses.db "SELECT COUNT(*) FROM responses" 2>/dev/null || echo "0")
    echo "   Respuestas almacenadas: $count"
else
    echo "   Base de datos: no creada aun"
fi

echo ""
echo "4. Scripts de demostracion:"
ls demo_*.sh 2>/dev/null | wc -l | xargs echo "   Scripts creados:"

echo ""
echo "VERIFICACION COMPLETADA"
echo "Para iniciar demostracion: ./run_demonstration.sh"
