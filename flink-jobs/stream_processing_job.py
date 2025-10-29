"""
Job de Flink real para procesamiento de streams
"""
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy
from pyflink.datastream.functions import MapFunction, FilterFunction
import json
import logging

class QualityScoringMapFunction(MapFunction):
    """Función para calcular calidad de respuestas"""
    
    def map(self, value):
        try:
            data = json.loads(value)
            response = data.get('llm_response', '')
            question = data.get('question_text', '')
            
            # Calcular score de calidad
            quality_score = self.calculate_quality_score(question, response)
            
            # Enriquecer datos
            data['quality_score'] = quality_score
            data['score_timestamp'] = self.get_current_timestamp()
            data['processed_by'] = 'flink-job'
            
            return json.dumps(data)
            
        except Exception as e:
            logging.error(f"Error processing message: {e}")
            return None
    
    def calculate_quality_score(self, question, response):
        """Calcular score de calidad (versión simplificada para Flink)"""
        score = 0.0
        
        # Factor 1: Longitud
        length_factor = min(len(response) / 150.0, 1.0)
        score += length_factor * 0.3
        
        # Factor 2: Estructura (oraciones completas)
        sentences = response.count('.') + response.count('!') + response.count('?')
        structure_factor = min(sentences / 3.0, 1.0)
        score += structure_factor * 0.4
        
        # Factor 3: Relevancia (palabras en común)
        question_words = set(question.lower().split())
        response_words = set(response.lower().split())
        if question_words:
            relevance_factor = len(question_words.intersection(response_words)) / len(question_words)
            score += min(relevance_factor, 1.0) * 0.3
        
        return min(score, 1.0)
    
    def get_current_timestamp(self):
        from datetime import datetime
        return datetime.now().isoformat()

class QualityFilterFunction(FilterFunction):
    """Filtrar respuestas basado en calidad"""
    
    def __init__(self, threshold=0.7):
        self.threshold = threshold
    
    def filter(self, value):
        try:
            if value is None:
                return False
            data = json.loads(value)
            score = data.get('quality_score', 0)
            return score >= self.threshold
        except:
            return False

class RetryFilterFunction(FilterFunction):
    """Filtrar respuestas para reintento"""
    
    def __init__(self, threshold=0.7):
        self.threshold = threshold
    
    def filter(self, value):
        try:
            if value is None:
                return False
            data = json.loads(value)
            score = data.get('quality_score', 0)
            retry_count = data.get('retry_count', 0)
            max_retries = data.get('max_retries', 3)
            
            # Reenviar si score bajo y no excede máximo de reintentos
            return score < self.threshold and retry_count < max_retries
        except:
            return False

def create_kafka_consumer(env, topic):
    """Crear consumidor de Kafka"""
    kafka_props = {
        'bootstrap.servers': 'kafka:9092',
        'group.id': 'flink-quality-group'
    }
    
    return env.add_source(
        FlinkKafkaConsumer(
            topic,
            SimpleStringSchema(),
            kafka_props
        ).set_start_from_earliest()
    )

def create_kafka_producer(topic):
    """Crear productor de Kafka"""
    kafka_props = {
        'bootstrap.servers': 'kafka:9092'
    }
    
    return FlinkKafkaProducer(
        topic,
        SimpleStringSchema(),
        kafka_props
    )

def main():
    # Configurar entorno de ejecución
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Añadir JAR de Kafka connector
    env.add_jars("file:///opt/flink/lib/flink-sql-connector-kafka-3.0.0-1.17.jar")
    
    logging.info("🚀 Iniciando job de Flink...")
    
    try:
        # Crear stream desde Kafka
        source_stream = create_kafka_consumer(env, 'successful-responses-topic')
        
        # Aplicar transformaciones
        scored_stream = source_stream.map(QualityScoringMapFunction())
        
        # Filtrar stream en dos caminos
        high_quality_stream = scored_stream.filter(QualityFilterFunction(threshold=0.7))
        retry_stream = scored_stream.filter(RetryFilterFunction(threshold=0.7))
        
        # Enviar a topics correspondientes
        high_quality_stream.add_sink(create_kafka_producer('validated-responses-topic'))
        retry_stream.add_sink(create_kafka_producer('retry-questions-topic'))
        
        # Ejecutar job
        env.execute("Yahoo Answers Quality Scoring Job")
        
    except Exception as e:
        logging.error(f"Error en job de Flink: {e}")
        raise

if __name__ == '__main__':
    main()
