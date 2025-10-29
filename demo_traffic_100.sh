#!/bin/bash
echo -e "\033[0;31mTRAFFIC GENERATOR - 100 CONSULTAS (CON CACHE)\033[0m"
echo "Iniciando envio de 100 preguntas del dataset..."
echo "Sistema verificara cache antes de procesar"
echo "=========================================="
python3 src/traffic_generator/main.py --num-questions 100 --delay 0.8
echo ""
echo -e "\033[1;33mRESUMEN EJECUCION:\033[0m"
echo "• 100 preguntas procesadas"
echo "• Sistema verifica cache en base de datos"
echo "• Preguntas nuevas van a Kafka → LLM → Flink → Storage"
echo "• Preguntas en cache se reutilizan inmediatamente"
echo "• Delay reducido a 0.8s para procesamiento mas rapido"
