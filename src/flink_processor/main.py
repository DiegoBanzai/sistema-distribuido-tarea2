import json
import time
import sys
import os
from confluent_kafka import Consumer, Producer

# Anadir el directorio config al path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from config.config import KAFKA_CONFIG, KAFKA_TOPICS
from config.dynamic_config import config_manager
from src.shared.utils import setup_logging
from src.scoring.quality_scorer import QualityScorer

class SimpleFlinkProcessor:
    def __init__(self):
        self.logger = setup_logging("FlinkProcessor")
        self.scorer = QualityScorer()
        
        # Configurar con valores dinamicos
        self.quality_threshold = config_manager.get_config('system', 'quality_threshold', 0.7)
        
        # Configurar consumidor
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
            'group.id': 'flink-consumer-group',
            'auto.offset.reset': 'earliest'
        })
        self.consumer.subscribe([KAFKA_TOPICS['successful_responses']])
        
        # Configurar productor
        self.producer = Producer({'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers']})
        
        # Estadisticas
        self.stats = {
            'total_processed': 0,
            'high_quality': 0,
            'low_quality': 0,
            'avg_score': 0.0,
            'last_config_check': time.time()
        }
        
        self.logger.info(f"Flink Processor iniciado - Umbral: {self.quality_threshold}")
    
    def check_config_updates(self):
        """Verificar actualizaciones de configuracion"""
        if time.time() - self.stats['last_config_check'] > 30:  # Cada 30 segundos
            new_threshold = config_manager.get_config('system', 'quality_threshold', 0.7)
            if new_threshold != self.quality_threshold:
                self.logger.info(f"Umbral actualizado: {self.quality_threshold} -> {new_threshold}")
                self.quality_threshold = new_threshold
            self.stats['last_config_check'] = time.time()
    
    def deliver_callback(self, err, msg):
        if err:
            self.logger.error(f'Error entregando mensaje: {err}')

    def process_response(self, response_data):
        try:
            # Verificar configuracion actualizada
            self.check_config_updates()
            
            question = response_data.get('question_text', '')
            response = response_data.get('llm_response', '')
            
            # Calcular score de calidad
            quality_score, score_components = self.scorer.calculate_overall_score(question, response)
            
            # Actualizar estadisticas
            self.stats['total_processed'] += 1
            self.stats['avg_score'] = (
                (self.stats['avg_score'] * (self.stats['total_processed'] - 1) + quality_score) 
                / self.stats['total_processed']
            )
            
            # Enriquecer datos con scoring
            response_data['quality_score'] = quality_score
            response_data['score_components'] = score_components
            response_data['processed_at'] = time.time()
            response_data['processor'] = 'python-fallback'
            response_data['quality_threshold'] = self.quality_threshold
            
            # Tomar decision basada en umbral dinamico
            if quality_score >= self.quality_threshold:
                self.producer.produce(
                    KAFKA_TOPICS['validated_responses'], 
                    json.dumps(response_data),
                    callback=self.deliver_callback
                )
                self.stats['high_quality'] += 1
                self.logger.info(f"VALIDA - Score: {quality_score:.3f} (Umbral: {self.quality_threshold})")
            else:
                current_retries = response_data.get('retry_count', 0)
                max_retries = config_manager.get_config('system', 'max_retries', 3)
                
                if current_retries < max_retries:
                    response_data['retry_count'] = current_retries + 1
                    self.producer.produce(
                        KAFKA_TOPICS['retry_questions'], 
                        json.dumps(response_data),
                        callback=self.deliver_callback
                    )
                    self.stats['low_quality'] += 1
                    self.logger.info(f"REENVIADA - Score: {quality_score:.3f} - Retry: {current_retries + 1}")
                else:
                    self.logger.warning(f"DESCARTADA - Maximo de reintentos - Score: {quality_score:.3f}")
            
            self.producer.poll(0)
            
            # Mostrar estadisticas periodicamente
            if self.stats['total_processed'] % 5 == 0:
                self.logger.info(f"Stats: {self.stats['high_quality']} validas, {self.stats['low_quality']} reenviadas, Score avg: {self.stats['avg_score']:.3f}")
                
        except Exception as e:
            self.logger.error(f"Error procesando respuesta: {e}")
    
    def start(self):
        self.logger.info("Flink Processor (Python) iniciado")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    self.logger.error(f"Error de consumer: {msg.error()}")
                    continue
                
                response_data = json.loads(msg.value())
                self.process_response(response_data)
                
        except KeyboardInterrupt:
            self.logger.info("Flink Processor detenido")
            self.logger.info(f"Resumen final: {self.stats}")
        finally:
            self.consumer.close()
            self.producer.flush()

if __name__ == "__main__":
    SimpleFlinkProcessor().start()