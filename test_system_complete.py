#!/usr/bin/env python3
"""
Sistema de Pruebas Completo - Valida el flujo end-to-end
"""
import time
import json
import sqlite3
from datetime import datetime
from src.shared.utils import setup_logging

class SystemTester:
    def __init__(self):
        self.logger = setup_logging("SystemTester")
        self.test_results = {
            'start_time': datetime.now(),
            'components_tested': 0,
            'tests_passed': 0,
            'tests_failed': 0,
            'details': {}
        }
    
    def test_kafka_infrastructure(self):
        """Prueba 1: Infraestructura Kafka"""
        self.logger.info("Probando infraestructura Kafka...")
        try:
            import subprocess
            # Verificar topics
            result = subprocess.run([
                'docker', 'exec', 'kafka', 
                'kafka-topics', '--list', '--bootstrap-server', 'localhost:9092'
            ], capture_output=True, text=True, timeout=10)
            
            required_topics = [
                'new-questions-topic',
                'successful-responses-topic', 
                'validated-responses-topic',
                'retry-questions-topic'
            ]
            
            topics_found = []
            for topic in required_topics:
                if topic in result.stdout:
                    topics_found.append(topic)
            
            success = len(topics_found) == len(required_topics)
            self.record_test("Kafka Topics", success, f"Topics encontrados: {topics_found}")
            return success
            
        except Exception as e:
            self.record_test("Kafka Topics", False, f"Error: {e}")
            return False
    
    def test_flink_infrastructure(self):
        """Prueba 2: Infraestructura Flink"""
        self.logger.info("Probando infraestructura Flink...")
        try:
            import requests
            response = requests.get("http://localhost:8081/taskmanagers", timeout=10)
            if response.status_code == 200:
                taskmanagers = response.json().get('taskmanagers', [])
                success = len(taskmanagers) > 0
                self.record_test("Flink Cluster", success, f"TaskManagers: {len(taskmanagers)}")
                return success
            else:
                self.record_test("Flink Cluster", False, f"Status: {response.status_code}")
                return False
        except Exception as e:
            self.record_test("Flink Cluster", False, f"Error: {e}")
            return False
    
    def test_database(self):
        """Prueba 3: Base de datos"""
        self.logger.info("Probando base de datos...")
        try:
            conn = sqlite3.connect('data/responses.db')
            cursor = conn.cursor()
            
            # Verificar tabla
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='responses'")
            table_exists = cursor.fetchone() is not None
            
            # Verificar estructura
            if table_exists:
                cursor.execute("PRAGMA table_info(responses)")
                columns = [col[1] for col in cursor.fetchall()]
                required_columns = ['question_id', 'question_text', 'llm_response', 'quality_score']
                has_required = all(col in columns for col in required_columns)
            else:
                has_required = False
            
            conn.close()
            
            self.record_test("Database", table_exists and has_required, 
                           f"Tabla: {table_exists}, Columnas: {has_required}")
            return table_exists and has_required
            
        except Exception as e:
            self.record_test("Database", False, f"Error: {e}")
            return False
    
    def test_component_imports(self):
        """Prueba 4: Importacion de componentes"""
        self.logger.info("Probando importacion de componentes...")
        try:
            components = [
                'src.llm_consumer.main',
                'src.flink_processor.main', 
                'src.storage.main',
                'src.traffic_generator.main',
                'src.flink_bridge.main',
                'src.scoring.quality_scorer'
            ]
            
            for component in components:
                __import__(component)
            
            self.record_test("Component Imports", True, f"Todos los {len(components)} componentes importados")
            return True
            
        except Exception as e:
            self.record_test("Component Imports", False, f"Error: {e}")
            return False
    
    def test_message_flow(self, num_messages=5):
        """Prueba 5: Flujo de mensajes (simulacion)"""
        self.logger.info("Probando flujo de mensajes...")
        try:
            from src.traffic_generator.main import TrafficGenerator
            from confluent_kafka import Consumer
            from config.config import KAFKA_CONFIG, KAFKA_TOPICS
            
            # Configurar consumer para monitorear
            consumer = Consumer({
                'bootstrap.servers': KAFKA_CONFIG['bootstrap.servers'],
                'group.id': 'test-consumer',
                'auto.offset.reset': 'earliest'
            })
            consumer.subscribe([KAFKA_TOPICS['new_questions']])
            
            # Generar preguntas de prueba
            generator = TrafficGenerator()
            test_questions = [
                "¿Cual es la capital de Francia?",
                "¿Como funciona la fotosintesis?",
                "¿Que es la inteligencia artificial?",
                "¿Cuales son los planetas del sistema solar?",
                "¿Como se hace el pan?"
            ]
            
            messages_sent = 0
            for question in test_questions[:num_messages]:
                if generator.send_question(question):
                    messages_sent += 1
            
            # Esperar y verificar que llegaron los mensajes
            time.sleep(3)
            messages_received = 0
            for _ in range(10):  # Intentar 10 veces
                msg = consumer.poll(1.0)
                if msg is not None and not msg.error():
                    messages_received += 1
            
            consumer.close()
            
            success = messages_received >= messages_sent
            self.record_test("Message Flow", success, 
                           f"Enviados: {messages_sent}, Recibidos: {messages_received}")
            return success
            
        except Exception as e:
            self.record_test("Message Flow", False, f"Error: {e}")
            return False
    
    def record_test(self, test_name, passed, details):
        """Registrar resultado de prueba"""
        self.test_results['components_tested'] += 1
        if passed:
            self.test_results['tests_passed'] += 1
            self.logger.info(f"{test_name}: {details}")
        else:
            self.test_results['tests_failed'] += 1
            self.logger.error(f"{test_name}: {details}")
        
        self.test_results['details'][test_name] = {
            'passed': passed,
            'details': details,
            'timestamp': datetime.now().isoformat()
        }
    
    def run_complete_test_suite(self):
        """Ejecutar suite completa de pruebas"""
        self.logger.info("INICIANDO SUITE COMPLETA DE PRUEBAS")
        self.logger.info("=" * 50)
        
        tests = [
            self.test_kafka_infrastructure,
            self.test_flink_infrastructure,
            self.test_database,
            self.test_component_imports,
            self.test_message_flow
        ]
        
        for test in tests:
            test()
            time.sleep(1)  # Pequeno delay entre pruebas
        
        # Generar reporte
        self.generate_test_report()
    
    def generate_test_report(self):
        """Generar reporte detallado de pruebas"""
        duration = datetime.now() - self.test_results['start_time']
        
        print("\n" + "=" * 60)
        print("REPORTE FINAL DE PRUEBAS - SISTEMA DISTRIBUIDO")
        print("=" * 60)
        print(f"Duracion: {duration}")
        print(f"Componentes probados: {self.test_results['components_tested']}")
        print(f"Pruebas exitosas: {self.test_results['tests_passed']}")
        print(f"Pruebas fallidas: {self.test_results['tests_failed']}")
        print(f"Tasa de exito: {(self.test_results['tests_passed']/self.test_results['components_tested'])*100:.1f}%")
        
        print("\nDETALLES POR COMPONENTE:")
        for test_name, result in self.test_results['details'].items():
            status = "PASO" if result['passed'] else "FALLO"
            print(f"   {status} {test_name}: {result['details']}")
        
        print("\nRECOMENDACIONES:")
        if self.test_results['tests_failed'] == 0:
            print("   ¡El sistema esta listo para la demostracion!")
            print("   Ejecutar: ./run_demonstration.sh")
        else:
            print("   Revisar los componentes marcados como fallidos")
            print("   Ejecutar pruebas individuales para diagnostico")
        
        print("=" * 60)

if __name__ == "__main__":
    tester = SystemTester()
    tester.run_complete_test_suite()