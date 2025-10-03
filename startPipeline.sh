#!/bin/bash
# NYC Taxi Streaming Pipeline - Complete Startup Script

echo "=== NYC Taxi Streaming Pipeline Startup ==="
echo "Starting all components..."

# Create necessary directories
mkdir -p data logs checkpoints results config

# Start the complete pipeline using docker-compose
echo "Starting infrastructure services..."
docker-compose up -d kafka zookeeper prometheus grafana node-exporter

echo "Waiting for services to be ready..."
sleep 30

echo "Starting main pipeline container..."
docker-compose up -d nyc-taxi-pipeline

echo "Creating Kafka topics..."
docker-compose exec nyc-taxi-pipeline bash /app/scripts/createTopics.sh

echo "Starting monitoring..."
docker-compose exec nyc-taxi-pipeline bash /app/scripts/startMonitoring.sh

echo "=== Pipeline Ready ==="
echo "Services:"
echo "- Kafka UI: http://localhost:8080"
echo "- Prometheus: http://localhost:9091"
echo "- Grafana: http://localhost:3001 (admin/admin123)"
echo "- Node Exporter: http://localhost:9100"
echo ""
echo "To start Spark jobs, run:"
echo "docker-compose exec nyc-taxi-pipeline bash"
echo "Then run your Spark jobs from inside the container"
