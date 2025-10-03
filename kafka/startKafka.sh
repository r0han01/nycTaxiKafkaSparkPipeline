#!/bin/bash

# Kafka Startup Script
echo "Starting Kafka infrastructure..."

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "Docker is not running. Please start Docker first."
    exit 1
fi

# Navigate to kafka directory
cd "$(dirname "$0")"

echo "Starting Kafka infrastructure..."
docker compose up -d

echo "Waiting for services to be healthy..."
sleep 30

echo "Checking service status..."
docker compose ps

echo "Kafka infrastructure started"
