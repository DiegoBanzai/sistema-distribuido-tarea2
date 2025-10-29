#!/usr/bin/env python3
"""
Prueba del sistema de cache - Verifica que se reutilicen respuestas existentes
"""
import sqlite3
import json
from src.traffic_generator.main import TrafficGenerator
from src.shared.utils import setup_logging

def test_cache_system():
    logger = setup_logging("CacheTest")
    logger.info("PROBANDO SISTEMA DE CACHE")
    
    # Primero, agregar algunas respuestas a la base de datos
    logger.info("1. Preparando base de datos con respuestas existentes...")
    
    conn = sqlite3.connect('data/responses.db')
    cursor = conn.cursor()
    
    # Agregar algunas respuestas de prueba
    test_responses = [
        ("¿Cuales son los beneficios del ejercicio regular para la salud cardiovascular?", 
         "El ejercicio regular mejora la salud cardiovascular fortaleciendo el corazon...", 0.85),
        ("¿Como funciona el proceso de fotosintesis en las plantas?", 
         "La fotosintesis es el proceso mediante el cual las plantas convierten la luz solar...", 0.78),
    ]
    
    for question, response, score in test_responses:
        cursor.execute('''
            INSERT OR REPLACE INTO responses 
            (question_id, question_text, llm_response, quality_score)
            VALUES (?, ?, ?, ?)
        ''', (f"test_{hash(question)}", question, response, score))
    
    conn.commit()
    conn.close()
    
    logger.info("2. Probando Traffic Generator con cache...")
    
    # Probar el generador
    generator = TrafficGenerator()
    
    # Estas preguntas deberian usar cache
    cached_questions = [
        "¿Cuales son los beneficios del ejercicio regular para la salud cardiovascular?",
        "¿Como funciona el proceso de fotosintesis en las plantas?",
    ]
    
    # Estas preguntas deberian ser nuevas
    new_questions = [
        "¿Que es un concepto completamente nuevo?",
        "¿Como funciona algo que no existe?"
    ]
    
    logger.info("3. Enviando preguntas (deberia detectar cache)...")
    
    for question in cached_questions + new_questions:
        result = generator.send_question(question)
        if result == "cached":
            logger.info(f"   CACHE: {question[:50]}...")
        elif result == "new":
            logger.info(f"   NUEVA: {question[:50]}...")
    
    generator.producer.flush()
    logger.info("Prueba de cache completada")

if __name__ == "__main__":
    test_cache_system()