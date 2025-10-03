#!/bin/bash

# Topic Creation Script
echo "Creating Kafka topics..."

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 10

# Create main taxi events topic
echo "Creating nycTaxiEvents topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic nycTaxiEvents \
  --partitions 12 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config min.insync.replicas=1 \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config segment.ms=3600000

# Create dead letter queue topic
echo "Creating nycTaxiEventsDlq topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic nycTaxiEventsDlq \
  --partitions 3 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=2592000000

# Create zone metrics topic
echo "Creating zoneMetrics topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic zoneMetrics \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

# Create payment metrics topic
echo "Creating paymentMetrics topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic paymentMetrics \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

# Create fraud alerts topic
echo "Creating fraudAlerts topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic fraudAlerts \
  --partitions 3 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=2592000000

# Create vendor metrics topic
echo "Creating vendorMetrics topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic vendorMetrics \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

# Create capacity metrics topic
echo "Creating capacityMetrics topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic capacityMetrics \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

# Create traffic metrics topic
echo "Creating trafficMetrics topic..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic trafficMetrics \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

echo "Topics created"
