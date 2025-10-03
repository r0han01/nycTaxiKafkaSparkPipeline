#!/bin/bash
# Start monitoring stack for NYC Taxi Pipeline

echo "Starting NYC Taxi Pipeline Monitoring..."

# Create monitoring network if it doesn't exist
docker network create monitoring 2>/dev/null || true

# Start monitoring services
echo "Starting Prometheus, Grafana, and Node Exporter..."
docker-compose -f docker-compose.monitoring.yml up -d

# Wait for services to be ready
echo "Waiting for services to start..."
sleep 10

# Check service status
echo "Checking service status..."
docker-compose -f docker-compose.monitoring.yml ps

echo ""
echo "Monitoring services started!"
echo "Access URLs:"
echo "- Prometheus: http://localhost:9091"
echo "- Grafana: http://localhost:3001 (admin/admin123)"
echo "- Node Exporter: http://localhost:9100/metrics"
echo ""
echo "To stop monitoring: docker-compose -f docker-compose.monitoring.yml down"
