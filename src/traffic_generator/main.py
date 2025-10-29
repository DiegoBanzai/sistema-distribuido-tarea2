import json
import time
import csv
import random
import sqlite3
import sys
import os
from confluent_kafka import Producer

# Anadir el directorio config al path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from config.config import KAFKA_CONFIG, KAFKA_TOPICS, DATA_PATHS
from src.shared.utils import setup_logging, generate_id, get_timestamp

class TrafficGenerator:
    def __init__(self):
        self.logger = setup_logging("TrafficGenerator")
        self.producer = Producer({'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers']})
        self.questions = self.load_questions()
        self.sent_count = 0
        self.cached_count = 0
        self.setup_database_connection()
        
    def setup_database_connection(self):
        """Configurar conexion a la base de datos para verificaciones"""
        try:
            self.db_conn = sqlite3.connect('data/responses.db')
            self.logger.info("Conexion a base de datos establecida")
        except Exception as e:
            self.logger.warning(f"No se pudo conectar a la base de datos: {e}")
            self.db_conn = None
    
    def check_existing_response(self, question_text):
        """Verificar si ya existe una respuesta para esta pregunta"""
        if not self.db_conn:
            return None
            
        try:
            cursor = self.db_conn.cursor()
            # Buscar respuestas similares (por simplicidad, busqueda exacta)
            cursor.execute(
                "SELECT question_id, llm_response, quality_score FROM responses WHERE question_text = ?",
                (question_text,)
            )
            result = cursor.fetchone()
            return result
        except Exception as e:
            self.logger.debug(f"Error verificando BD: {e}")
            return None
    
    def deliver_callback(self, err, msg):
        """Callback para entrega de mensajes"""
        if err:
            self.logger.error(f'Error entregando mensaje: {err}')
        else:
            self.logger.debug(f'Mensaje entregado a {msg.topic()}')

    def load_questions(self):
        """Cargar preguntas del dataset"""
        questions = []
        try:
            with open(DATA_PATHS['dataset'], 'r', encoding='utf-8', errors='ignore') as f:
                reader = csv.DictReader(f)
                for i, row in enumerate(reader):
                    if i >= 300:  # Cargar mas preguntas para pruebas
                        break
                    # Buscar columnas que puedan contener preguntas
                    for col, value in row.items():
                        if value and len(str(value).strip()) > 20:
                            questions.append(str(value).strip()[:200])
                            break
                    
                    # Si no encontramos buena pregunta, usar una generica
                    if len(questions) <= i:
                        questions.append(f"Pregunta de ejemplo numero {i+1} sobre diversos temas")
            
            self.logger.info(f"Dataset cargado: {len(questions)} preguntas")
            return questions
            
        except Exception as e:
            self.logger.error(f"Error cargando dataset: {e}")
            # Preguntas de respaldo
            return [
                "¿Cuales son los beneficios del ejercicio regular para la salud cardiovascular?",
                "¿Como funciona el proceso de fotosintesis en las plantas?",
                "¿Que factores influyen en el cambio climatico global?",
                "¿Cual es la importancia de la inteligencia artificial en la medicina moderna?",
                "¿Como se puede mejorar la educacion en areas rurales?"
            ]
    
    def send_question(self, question_text, category="general"):
        try:
            # PRIMERO: Verificar si ya existe respuesta en la base de datos
            existing_response = self.check_existing_response(question_text)
            
            if existing_response:
                question_id, cached_response, quality_score = existing_response
                self.cached_count += 1
                self.logger.info(f"USANDO CACHE [{self.cached_count}]: {question_text[:50]}...")
                self.logger.info(f"   Score: {quality_score:.3f} - Respuesta: {cached_response[:50]}...")
                return "cached"
            
            # Si no existe, crear mensaje nuevo
            message = {
                "question_id": generate_id(),
                "question_text": question_text,
                "category": category,
                "timestamp": get_timestamp(),
                "retry_count": 0,
                "max_retries": 3
            }
            
            self.producer.produce(
                KAFKA_TOPICS['new_questions'], 
                json.dumps(message),
                key=message['question_id'],
                callback=self.deliver_callback
            )
            self.producer.poll(0)
            
            self.sent_count += 1
            self.logger.info(f"NUEVA [{self.sent_count}]: {question_text[:60]}...")
            return "new"
            
        except Exception as e:
            self.logger.error(f"Error enviando pregunta: {e}")
            return "error"
    
    def run_batch(self, num_questions=10, delay=1.5):
        """Ejecutar envio por lotes"""
        self.logger.info(f"Iniciando envio por lotes: {num_questions} preguntas")
        self.logger.info("Verificando cache antes de enviar...")
        
        questions_to_send = min(num_questions, len(self.questions))
        stats = {'new': 0, 'cached': 0, 'error': 0}
        
        for i in range(questions_to_send):
            question_text = self.questions[i]
            category = f"category_{random.randint(1, 5)}"  # Categorias simuladas
            
            result = self.send_question(question_text, category)
            stats[result] += 1
            
            time.sleep(delay)
        
        self.producer.flush()
        
        # Mostrar estadisticas finales
        self.logger.info(f"Lote completado:")
        self.logger.info(f"   Nuevas enviadas: {stats['new']}")
        self.logger.info(f"   Cache utilizadas: {stats['cached']}") 
        self.logger.info(f"   Errores: {stats['error']}")
        self.logger.info(f"   Total procesadas: {stats['new'] + stats['cached']}")
    
    def run_continuous(self, questions_per_minute=3):
        """Ejecutar envio continuo"""
        self.logger.info(f"Iniciando modo continuo: {questions_per_minute} preguntas/minuto")
        delay = 60.0 / questions_per_minute
        
        i = 0
        stats = {'new': 0, 'cached': 0, 'error': 0}
        
        try:
            while True:
                if i >= len(self.questions):
                    i = 0  # Reiniciar
                    
                question_text = self.questions[i]
                category = f"category_{random.randint(1, 5)}"
                
                result = self.send_question(question_text, category)
                stats[result] += 1
                i += 1
                
                # Mostrar estadisticas cada 10 preguntas
                if (stats['new'] + stats['cached']) % 10 == 0:
                    total = stats['new'] + stats['cached'] + stats['error']
                    self.logger.info(f"Progreso: {stats['new']} nuevas, {stats['cached']} cache, {stats['error']} errores")
                
                time.sleep(delay)
                
        except KeyboardInterrupt:
            self.logger.info("Generador detenido")
            total = stats['new'] + stats['cached'] + stats['error']
            self.logger.info(f"Resumen: {stats['new']} nuevas, {stats['cached']} cache, {stats['error']} errores")
            self.producer.flush()
    
    def __del__(self):
        """Cerrar conexion a la base de datos"""
        if hasattr(self, 'db_conn') and self.db_conn:
            self.db_conn.close()

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Generador de Trafico Mejorado')
    parser.add_argument('--mode', choices=['batch', 'continuous'], default='batch',
                       help='Modo de operacion')
    parser.add_argument('--num-questions', type=int, default=15,
                       help='Numero de preguntas (modo batch)')
    parser.add_argument('--rate', type=int, default=3,
                       help='Preguntas por minuto (modo continuo)')
    parser.add_argument('--delay', type=float, default=1.5,
                       help='Delay entre preguntas (modo batch)')
    
    args = parser.parse_args()
    
    generator = TrafficGenerator()
    
    try:
        if args.mode == 'batch':
            generator.run_batch(args.num_questions, args.delay)
        else:
            generator.run_continuous(args.rate)
    except KeyboardInterrupt:
        generator.logger.info("Generador detenido por usuario")
    except Exception as e:
        generator.logger.error(f"Error en generador: {e}")