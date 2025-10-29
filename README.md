# Sistema Distribuido - Procesamiento de Preguntas y Respuestas

## Descripción
Sistema distribuido asíncrono para procesamiento de preguntas y respuestas utilizando Apache Kafka y Flink. El sistema simula un pipeline completo desde la generación de preguntas hasta el almacenamiento de respuestas validadas.

## Arquitectura
[Dataset] → [Traffic Generator] → [Kafka] → [LLM Consumer] → [Kafka] →
[Flink Processor] → [Kafka] → [Storage] → [Database]
↖[Reintentos]↙

## Tecnologías
- **Apache Kafka**: Mensajería asíncrona
- **Apache Flink**: Procesamiento en tiempo real 
- **Docker**: Contenerización de servicios
- **Python 3.12**: Lógica de aplicación
- **SQLite**: Almacenamiento persistente

## Instalación y Ejecución

```bash
# Instalar Docker y Docker Compose
sudo apt update
sudo apt install docker.io docker-compose

# 1. Clonar repositorio
git clone <tu-repositorio>
cd sistema-distribuido-tarea2

# 2. Configurar entorno
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 3. Levantar infraestructura
docker-compose up -d

# Terminal 1: Monitoreo
./demo_flink_bridge.sh

# Terminal 2: Procesamiento LLM  
./demo_llm_consumer.sh

# Terminal 3: Scoring de calidad
./demo_flink_processor.sh

# Terminal 4: Almacenamiento
./demo_storage.sh

# Terminal 5: Generación de tráfico (20 preguntas)
./demo_traffic_20.sh

# Terminal 6: Monitoreo general
./demo_monitor.sh

Flink UI: http://localhost:8081
Kafka UI: http://localhost:8080



