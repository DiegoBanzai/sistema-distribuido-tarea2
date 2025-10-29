"""
Script de monitoreo - Verifica estado de topics y mensajes
"""
import json
from kafka import KafkaConsumer
from config.config import KAFKA_CONFIG, KAFKA_TOPICS
from src.shared.utils import setup_logging

class SystemMonitor:
    def __init__(self):
        self.logger = setup_logging("SystemMonitor")
        self.consumers = {}
        
    def setup_consumer(self, topic):
        """Configurar consumidor para un topic"""
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_CONFIG['bootstrap.servers'],
            group_id=f'monitor-{topic}',
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=False
        )
        return consumer
    
    def monitor_all_topics(self):
        """Monitorear todos los topics importantes"""
        topics_to_monitor = [
            KAFKA_TOPICS['new_questions'],
            KAFKA_TOPICS['successful_responses'], 
            KAFKA_TOPICS['failed_responses'],
            KAFKA_TOPICS['validated_responses'],
            KAFKA_TOPICS['retry_questions']
        ]
        
        self.logger.info("Iniciando monitoreo de todos los topics...")
        
        for topic in topics_to_monitor:
            self.consumers[topic] = self.setup_consumer(topic)
            self.logger.info(f"   Monitoreando: {topic}")
        
        try:
            while True:
                for topic, consumer in self.consumers.items():
                    messages = consumer.poll(timeout_ms=1000)
                    
                    for topic_partition, messages_list in messages.items():
                        for message in messages_list:
                            self.logger.info(f"[{topic}] Mensaje: {message.value['question_id']}")
                            
        except KeyboardInterrupt:
            self.logger.info("Monitoreo detenido por el usuario")
        finally:
            for consumer in self.consumers.values():
                consumer.close()

    def quick_status(self):
        """Estado rapido del sistema"""
        from kafka import KafkaAdminClient
        from kafka.admin import ConfigResource, ConfigResourceType
        
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=KAFKA_CONFIG['bootstrap.servers']
            )
            
            topics = admin_client.list_topics()
            kafka_topics = [topic for topic in topics if not topic.startswith('_')]
            
            self.logger.info("ESTADO DEL SISTEMA:")
            self.logger.info(f"   Topics activos: {len(kafka_topics)}")
            
            for topic in kafka_topics:
                self.logger.info(f"   - {topic}")
                
        except Exception as e:
            self.logger.error(f"Error obteniendo estado: {e}")

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Monitor del Sistema')
    parser.add_argument('--mode', choices=['monitor', 'status'], default='status',
                       help='Modo de operacion')
    
    args = parser.parse_args()
    
    monitor = SystemMonitor()
    
    if args.mode == 'monitor':
        monitor.monitor_all_topics()
    else:
        monitor.quick_status()
