"""
Bridge entre Kafka y Flink - Monitorea y gestiona el job de Flink
"""
import time
import requests
import json
from confluent_kafka import Consumer, Producer
import sys
import os

# Anadir el directorio config al path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from config.config import KAFKA_CONFIG, KAFKA_TOPICS, FLINK_CONFIG
from src.shared.utils import setup_logging

class FlinkBridge:
    def __init__(self):
        self.logger = setup_logging("FlinkBridge")
        self.flink_url = FLINK_CONFIG['jobmanager_url']
        
        # Consumer para monitoreo
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
            'group.id': 'flink-bridge-group',
            'auto.offset.reset': 'earliest'
        })
        self.consumer.subscribe([KAFKA_TOPICS['successful_responses']])
        
        self.stats = {
            'messages_received': 0,
            'last_check': time.time()
        }
    
    def check_flink_status(self):
        """Verificar estado del cluster Flink"""
        try:
            response = requests.get(f"{self.flink_url}/taskmanagers", timeout=5)
            if response.status_code == 200:
                data = response.json()
                taskmanagers = data.get('taskmanagers', [])
                self.logger.info(f"Flink activo - TaskManagers: {len(taskmanagers)}")
                return True
            else:
                self.logger.warning(f"Flink no responde: {response.status_code}")
                return False
        except Exception as e:
            self.logger.error(f"Error conectando a Flink: {e}")
            return False
    
    def get_flink_jobs(self):
        """Obtener jobs de Flink ejecutandose"""
        try:
            response = requests.get(f"{self.flink_url}/jobs", timeout=5)
            if response.status_code == 200:
                jobs = response.json().get('jobs', [])
                running_jobs = [job for job in jobs if job.get('status') == 'RUNNING']
                self.logger.info(f"Jobs Flink ejecutandose: {len(running_jobs)}")
                return running_jobs
            return []
        except Exception as e:
            self.logger.error(f"Error obteniendo jobs Flink: {e}")
            return []
    
    def monitor_stream(self):
        """Monitorear stream y reportar metricas"""
        self.logger.info("Iniciando monitoreo Flink Bridge")
        
        try:
            while True:
                # Verificar estado de Flink periodicamente
                if time.time() - self.stats['last_check'] > 30:  # Cada 30 segundos
                    self.check_flink_status()
                    self.get_flink_jobs()
                    self.stats['last_check'] = time.time()
                
                # Monitorear mensajes
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                
                if msg.error():
                    self.logger.error(f"Error de consumer: {msg.error()}")
                    continue
                
                self.stats['messages_received'] += 1
                
                # Log cada 10 mensajes
                if self.stats['messages_received'] % 10 == 0:
                    self.logger.info(f"Mensajes monitorizados: {self.stats['messages_received']}")
                
        except KeyboardInterrupt:
            self.logger.info("Flink Bridge detenido")
        finally:
            self.consumer.close()
    
    def start(self):
        """Iniciar bridge"""
        self.logger.info("Flink Bridge iniciado")
        
        # Verificar estado inicial
        if self.check_flink_status():
            self.logger.info("Flink listo para procesamiento en tiempo real")
        else:
            self.logger.warning("Flink no disponible - Usando procesador Python como fallback")
        
        self.monitor_stream()

if __name__ == "__main__":
    bridge = FlinkBridge()
    bridge.start()