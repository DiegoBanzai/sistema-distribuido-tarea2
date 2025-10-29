#!/bin/bash
echo -e "\033[0;35mTRAFFIC GENERATOR - 50 CONSULTAS\033[0m"
echo "Iniciando envio de 50 preguntas del dataset..."
echo "=========================================="
python3 src/traffic_generator/main.py --num-questions 50 --delay 1.0
