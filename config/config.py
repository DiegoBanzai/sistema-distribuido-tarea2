import os
from dotenv import load_dotenv

load_dotenv()

# Configuración de Kafka
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'distributed-system-group',
    'auto.offset.reset': 'earliest'
}

# Topics de Kafka
KAFKA_TOPICS = {
    'new_questions': 'new-questions-topic',
    'successful_responses': 'successful-responses-topic', 
    'failed_responses': 'failed-responses-topic',
    'validated_responses': 'validated-responses-topic',
    'retry_questions': 'retry-questions-topic'
}

# Configuración Flink
FLINK_CONFIG = {
    'jobmanager_url': 'http://localhost:8081',
    'parallelism': 1
}

# Umbral de calidad para respuestas
QUALITY_THRESHOLD = 0.7

# Configuración de reintentos
RETRY_CONFIG = {
    'max_retries': 3,
    'backoff_factor': 2,
    'initial_delay': 1
}

# Rutas de archivos
DATA_PATHS = {
    'dataset': 'data/yahoo_answers_final.csv',
    'logs': 'logs/'
}

# Configuración del dataset
DATASET_CONFIG = {
    'max_questions': 50,  # Límite para pruebas
    'batch_size': 10
}
