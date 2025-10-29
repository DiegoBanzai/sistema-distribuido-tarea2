#!/bin/bash
echo -e "\033[0;31mTRAFFIC GENERATOR - 20 CONSULTAS (CON CACHE)\033[0m"
echo "Iniciando envio de 20 preguntas del dataset..."
echo "Sistema verificara cache antes de procesar"
echo "=========================================="
python3 src/traffic_generator/main.py --num-questions 20 --delay 1.0
echo ""
echo -e "\033[1;33mRESUMEN EJECUCION:\033[0m"
echo "• 20 preguntas procesadas"
echo "• Sistema verifica cache en base de datos"
echo "• Preguntas nuevas van a Kafka → LLM → Flink → Storage"
echo "• Preguntas en cache se reutilizan inmediatamente"
echo "• Revisa los logs para ver cuantas usaron cache"
