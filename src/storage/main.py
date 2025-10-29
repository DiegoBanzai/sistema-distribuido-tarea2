import json
import sqlite3
import sys
import os
from datetime import datetime
from confluent_kafka import Consumer

# Anadir el directorio config al path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from config.config import KAFKA_CONFIG, KAFKA_TOPICS
from src.shared.utils import setup_logging

class StorageManager:
    def __init__(self):
        self.logger = setup_logging("StorageManager")
        self.setup_database()
        
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
            'group.id': 'storage-consumer-group',
            'auto.offset.reset': 'earliest'
        })
        self.consumer.subscribe([KAFKA_TOPICS['validated_responses']])
        
        self.stats = {
            'stored': 0,
            'errors': 0
        }
        
    def setup_database(self):
        self.conn = sqlite3.connect('data/responses.db')
        self.cursor = self.conn.cursor()
        self.cursor.execute('''
            CREATE TABLE IF NOT EXISTS responses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                question_id TEXT UNIQUE,
                question_text TEXT,
                llm_response TEXT,
                model_used TEXT,
                quality_score REAL,
                score_components TEXT,
                timestamp TEXT,
                processing_time REAL,
                retry_count INTEGER,
                stored_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        self.conn.commit()
        self.logger.info("Base de datos mejorada lista")
    
    def store_response(self, response_data):
        try:
            self.cursor.execute('''
                INSERT OR REPLACE INTO responses 
                (question_id, question_text, llm_response, model_used, quality_score, 
                 score_components, timestamp, processing_time, retry_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                response_data['question_id'],
                response_data['question_text'],
                response_data['llm_response'],
                response_data.get('model_used', 'unknown'),
                response_data.get('quality_score', 0.0),
                json.dumps(response_data.get('score_components', {})),
                response_data['timestamp'],
                response_data.get('processing_time', 0.0),
                response_data.get('retry_count', 0)
            ))
            self.conn.commit()
            self.stats['stored'] += 1
            
            quality_score = response_data.get('quality_score', 0)
            self.logger.info(f"Almacenada: {response_data['question_id'][:8]} - Score: {quality_score:.3f}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error almacenando: {e}")
            self.stats['errors'] += 1
            return False
    
    def get_database_stats(self):
        """Obtener estadisticas de la base de datos"""
        try:
            self.cursor.execute('SELECT COUNT(*) as total, AVG(quality_score) as avg_score FROM responses')
            result = self.cursor.fetchone()
            return {
                'total_responses': result[0],
                'average_score': result[1] or 0.0
            }
        except Exception as e:
            self.logger.error(f"Error obteniendo estadisticas: {e}")
            return {'total_responses': 0, 'average_score': 0.0}
    
    def start(self):
        self.logger.info("Storage Manager mejorado iniciado")
        self.logger.info("Almacenamiento con metricas de calidad activado")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    self.logger.error(f"Error: {msg.error()}")
                    continue
                
                response_data = json.loads(msg.value())
                self.store_response(response_data)
                
                # Mostrar estadisticas periodicamente
                if self.stats['stored'] % 5 == 0:
                    db_stats = self.get_database_stats()
                    self.logger.info(f"Almacenadas: {self.stats['stored']} - Total en DB: {db_stats['total_responses']} - Score promedio: {db_stats['average_score']:.3f}")
                
        except KeyboardInterrupt:
            self.logger.info("Storage Manager detenido")
            final_stats = self.get_database_stats()
            self.logger.info(f"Resumen final: {self.stats['stored']} almacenadas, {self.stats['errors']} errores")
            self.logger.info(f"Base de datos: {final_stats['total_responses']} respuestas, score promedio: {final_stats['average_score']:.3f}")
        finally:
            self.consumer.close()
            self.conn.close()

if __name__ == "__main__":
    StorageManager().start()