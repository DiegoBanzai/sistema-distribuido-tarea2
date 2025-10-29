"""
Consumidor LLM - Procesa preguntas y obtiene respuestas del LLM
"""
import json
import time
import random
import sys
import os
from confluent_kafka import Consumer, Producer

# Anadir el directorio config al path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from config.config import KAFKA_CONFIG, KAFKA_TOPICS
from src.shared.utils import setup_logging, get_timestamp

class LLMConsumer:
    def __init__(self):
        self.logger = setup_logging("LLMConsumer")
        
        # Configurar consumidor para nuevas preguntas y reintentos
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
            'group.id': 'llm-consumer-group',
            'auto.offset.reset': 'earliest'
        })
        self.consumer.subscribe([KAFKA_TOPICS['new_questions'], KAFKA_TOPICS['retry_questions']])
        
        # Configurar productor
        self.producer = Producer({'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers']})
        
        self.stats = {
            'processed': 0,
            'errors': 0,
            'retries_processed': 0
        }
    
    def deliver_callback(self, err, msg):
        """Callback para entrega de mensajes"""
        if err:
            self.logger.error(f'Error entregando mensaje: {err}')

    def mock_llm_call(self, question_text, retry_count=0):
        """Simulacion mejorada de LLM con variabilidad en calidad"""
        time.sleep(1 + (retry_count * 0.5))  # Mas lento en reintentos
        
        # Simular diferentes calidades de respuesta basado en reintentos
        base_responses = [
            f"Esta es una respuesta detallada y bien estructurada para: {question_text}. Incluye explicaciones completas y ejemplos relevantes.",
            f"Basado en analisis exhaustivo, la respuesta a '{question_text}' es la siguiente: se consideran multiples perspectivas y se proporciona contexto historico.",
            f"Respuesta completa para: {question_text}. Primero, analicemos el contexto. Segundo, consideremos las implicaciones. Finalmente, conclusiones practicas."
        ]
        
        poor_responses = [
            f"Respuesta corta: {question_text}",
            f"OK: {question_text}",
            f"No se mucho sobre: {question_text}"
        ]
        
        # En reintentos, aumentar probabilidad de mejor respuesta
        if retry_count > 0:
            # 80% de probabilidad de buena respuesta en reintentos
            responses = base_responses * 4 + poor_responses
        else:
            # 50% de probabilidad de buena respuesta inicial
            responses = base_responses + poor_responses
            
        return random.choice(responses)
    
    def process_question(self, question_data, topic):
        try:
            is_retry = topic == KAFKA_TOPICS['retry_questions']
            retry_count = question_data.get('retry_count', 0)
            
            self.logger.info(f"Procesando {'reintento' if is_retry else 'nueva'} pregunta: {question_data['question_text'][:50]}...")
            self.logger.info(f"   Retry count: {retry_count}")
            
            # Simular ocasionalmente errores de LLM
            if random.random() < 0.1:  # 10% de probabilidad de error
                raise Exception("Error simulado de API LLM: rate limit exceeded")
            
            response = self.mock_llm_call(question_data['question_text'], retry_count)
            
            response_message = {
                "question_id": question_data["question_id"],
                "question_text": question_data["question_text"],
                "llm_response": response,
                "model_used": "mock-llm-v2",
                "timestamp": get_timestamp(),
                "retry_count": retry_count,
                "max_retries": question_data.get('max_retries', 3),
                "processing_time": 1.0 + (retry_count * 0.5)
            }
            
            self.producer.produce(
                KAFKA_TOPICS['successful_responses'], 
                json.dumps(response_message),
                callback=self.deliver_callback
            )
            self.producer.poll(0)
            
            self.stats['processed'] += 1
            if is_retry:
                self.stats['retries_processed'] += 1
                
            self.logger.info(f"Respuesta generada - Longitud: {len(response)} chars")
            
        except Exception as e:
            self.logger.error(f"Error procesando pregunta: {e}")
            self.stats['errors'] += 1
            
            # Enviar mensaje de error
            error_message = {
                "question_id": question_data["question_id"],
                "question_text": question_data["question_text"],
                "error_type": "llm_api_error",
                "error_message": str(e),
                "timestamp": get_timestamp(),
                "retry_count": question_data.get('retry_count', 0),
                "retry_after": 30  # Reintentar despues de 30 segundos
            }
            
            self.producer.produce(
                KAFKA_TOPICS['failed_responses'], 
                json.dumps(error_message),
                callback=self.deliver_callback
            )
            self.producer.poll(0)
    
    def start(self):
        self.logger.info("LLM Consumer mejorado iniciado")
        self.logger.info("Manejo de reintentos y errores activado")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    self.logger.error(f"Error de consumer: {msg.error()}")
                    continue
                
                question_data = json.loads(msg.value())
                self.process_question(question_data, msg.topic())
                
                # Mostrar estadisticas periodicamente
                if self.stats['processed'] % 5 == 0:
                    self.logger.info(f"Estadisticas: {self.stats['processed']} procesadas, {self.stats['retries_processed']} reintentos, {self.stats['errors']} errores")
                
        except KeyboardInterrupt:
            self.logger.info("LLM Consumer detenido")
            self.logger.info(f"Resumen final: {self.stats}")
        finally:
            self.consumer.close()
            self.producer.flush()

if __name__ == "__main__":
    LLMConsumer().start()