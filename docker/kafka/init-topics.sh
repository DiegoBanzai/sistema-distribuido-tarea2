#!/bin/bash

echo "🕒 Esperando a que Kafka esté listo..."
sleep 30

# Crear todos los topics necesarios
docker exec kafka kafka-topics --create --if-not-e xists --bootstrap-server localhost:9092 --topic new-questions-topic --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic successful-responses-topic --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic failed-responses-topic --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic validated-responses-topic --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic retry-questions-topic --partitions 3 --replication-factor 1

echo "✅ Topics creados:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
