#!/bin/bash
echo -e "\033[1;36mMONITOREO EN TIEMPO REAL\033[0m"
echo "Mostrando metricas cada 10 segundos..."
echo "=========================================="

while true; do
    echo ""
    echo "=== $(date '+%H:%M:%S') ==="
    
    # Kafka topics
    echo -e "\033[1;34mKAFKA TOPICS:\033[0m"
    docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep -v "^_" | while read topic; do
        if [ ! -z "$topic" ]; then
            count=$(docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic "$topic" --time -1 2>/dev/null | awk -F: '{sum += $3} END {print sum+0}')
            echo "  $topic: $count mensajes"
        fi
    done
    
    # Base de datos
    echo -e "\033[1;32mBASE DE DATOS:\033[0m"
    if [ -f "data/responses.db" ]; then
        count=$(sqlite3 data/responses.db "SELECT COUNT(*) FROM responses" 2>/dev/null || echo "0")
        avg_score=$(sqlite3 data/responses.db "SELECT AVG(quality_score) FROM responses" 2>/dev/null || echo "0")
        echo "  Respuestas almacenadas: $count"
        printf "  Score promedio: %.3f\n" $avg_score
        
        # Ultimas 3 respuestas
        echo "  Ultimas respuestas:"
        sqlite3 data/responses.db "SELECT question_id, quality_score FROM responses ORDER BY stored_at DESC LIMIT 3" 2>/dev/null | while read line; do
            if [ ! -z "$line" ]; then
                id=$(echo "$line" | cut -d'|' -f1)
                score=$(echo "$line" | cut -d'|' -f2)
                printf "    - %.8s... (score: %.3f)\n" "$id" "$score"
            fi
        done
    else
        echo "  Base de datos no creada aun"
    fi
    
    # Servicios
    echo -e "\033[1;33mSERVICIOS:\033[0m"
    echo "  Flink UI: http://localhost:8081"
    echo "  Kafka UI: http://localhost:8080"
    echo "  Presiona Ctrl+C para detener"
    
    sleep 10
done
