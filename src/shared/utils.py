import json
import uuid
import logging
from datetime import datetime
from confluent_kafka import Producer, Consumer
from config.config import KAFKA_CONFIG, KAFKA_TOPICS

def setup_logging(component_name):
    logger = logging.getLogger(component_name)
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(f'%(asctime)s - {component_name} - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger

def generate_id():
    return str(uuid.uuid4())

def get_timestamp():
    return datetime.now().isoformat()

def create_kafka_producer():
    return Producer({'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers']})

def create_kafka_consumer(topic, group_id=None):
    consumer = Consumer({
        'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
        'group.id': group_id or 'default-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe([topic])
    return consumer
