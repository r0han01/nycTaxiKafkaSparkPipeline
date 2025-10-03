#!/bin/bash
# Auto-cleanup script to stop all services and delete topics
echo "Starting Auto-Cleanup..."

# Stop all Spark jobs
echo "Stopping Spark jobs..."
pkill -f "runZoneMetricsJob"
pkill -f "runPaymentMetricsJob" 
pkill -f "runVendorMetricsJob"
pkill -f "runTrafficMetricsJob"
pkill -f "runProducer"

# Stop Kafka consumers
echo "Stopping Kafka consumers..."
pkill -f "kafka-console-consumer"
pkill -f "fileSinkConsumer"
pkill -f "nycTaxiDataExporter"

# Delete all topics
echo "Deleting Kafka topics..."
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic nycTaxiEvents
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic zoneMetrics
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic paymentMetrics
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic vendorMetrics
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic trafficMetrics
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic nycTaxiEventsDlq

# Clean up checkpoint directories
echo "Cleaning checkpoint directories..."
rm -rf /tmp/nyc_taxi_checkpoints/zone_metrics
rm -rf /tmp/nyc_taxi_checkpoints/payment_metrics
rm -rf /tmp/nyc_taxi_checkpoints/vendor_metrics
rm -rf /tmp/nyc_taxi_checkpoints/traffic_metrics

# Clean up log files
echo "Cleaning log files..."
rm -f /tmp/zone_metrics_job.log
rm -f /tmp/payment_metrics_job.log
rm -f /tmp/vendor_metrics_job.log
rm -f /tmp/traffic_metrics_job.log
rm -f /tmp/full_35m_dataset.log
rm -f /tmp/data_exporter.log

# Clean up results files
echo "Cleaning results files..."
rm -f /home/r0han/personalProjects/nycTaxiStreamingPipeline/spark/config/results/nycTaxiEventsResults.jsonl
rm -f /home/r0han/personalProjects/nycTaxiStreamingPipeline/spark/config/results/zoneMetricsResults.jsonl
rm -f /home/r0han/personalProjects/nycTaxiStreamingPipeline/spark/config/results/paymentMetricsResults.jsonl
rm -f /home/r0han/personalProjects/nycTaxiStreamingPipeline/spark/config/results/vendorMetricsResults.jsonl
rm -f /home/r0han/personalProjects/nycTaxiStreamingPipeline/spark/config/results/trafficMetricsResults.jsonl

echo "Cleanup complete"
