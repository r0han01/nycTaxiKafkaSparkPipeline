# NYC Taxi Real-Time Analytics Pipeline

A comprehensive streaming data pipeline that processes NYC taxi trip data in real-time using Apache Kafka, Spark Streaming, and modern monitoring tools. This project transforms raw parquet data into actionable insights with live dashboards and analytics.

## What This Does

This pipeline takes historical NYC taxi trip data and creates a real-time streaming experience. Think of it as taking a massive Excel file and turning it into a live, breathing system that processes taxi trips as they happen, generates analytics on the fly, and displays everything in beautiful dashboards.

## Architecture Overview

```
Parquet Data → Kafka Producer → Kafka Topics → Spark Streaming → Analytics Topics → Dashboards
```

The system reads taxi trip data, streams it through Kafka, processes it with Spark in real-time, and generates metrics that feed into monitoring dashboards. It's like having a live command center for NYC taxi operations.

## Project Structure

### Core Components

**`producers/`** - Data ingestion and streaming
- `nycTaxiReplayProducer/` - Main producer that reads parquet files and streams to Kafka
  - `nycTaxiReplayProducer.py` - Core producer logic
  - `nycTaxiDataTransformer.py` - Transforms raw data to streaming format
  - `runProducerTest.py` - Test mode (1000 events)
  - `runProducerFull.py` - Full dataset processing

**`spark/`** - Real-time analytics processing
- `streamingJobs/` - Spark streaming applications
  - `runZoneMetricsJob.py` - Zone-based trip analytics
  - `runPaymentMetricsJob.py` - Payment method analysis
  - `runVendorMetricsJob.py` - Taxi vendor performance
  - `runTrafficMetricsJob.py` - Route and traffic patterns
- `config/` - Configuration files and results
  - `results/` - Generated analytics output
  - `cleanup.sh` - Cleanup script for stopping services

**`kafka/`** - Message streaming infrastructure
- `docker-compose.yml` - Kafka and Zookeeper setup
- `startKafka.sh` - Kafka startup script
- `createTopics.sh` - Topic creation script

**`monitoring/`** - Observability and dashboards
- `docker-compose.monitoring.yml` - Prometheus, Grafana, Node Exporter
- `prometheus/` - Metrics collection configuration
- `grafana/` - Dashboard definitions and provisioning

### Configuration Files

**`kafka/schemas/`** - Data validation schemas
- `nycTaxiEventSchema.json` - Event structure validation

**`spark/config/`** - Spark job configurations
- `*MetricsConfig.json` - Individual job settings
- `results/` - Analytics output files

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.11+ (for local development)
- Java 11+ (for Spark)

### Quick Start with Docker

The easiest way to get everything running:

```bash
# Clone the repository
git clone [repository-url]
cd nycTaxiRealTimeAnalytics

# Start the entire pipeline
./startPipeline.sh
```

This single command will:
- Start Kafka and Zookeeper
- Launch monitoring services (Prometheus, Grafana)
- Create necessary Kafka topics
- Make everything ready for data processing

### Manual Setup (Step by Step)

If you prefer to understand each component:

```bash
# 1. Start Kafka infrastructure
cd kafka
docker-compose up -d
./createTopics.sh

# 2. Start monitoring
cd ../monitoring
docker-compose -f docker-compose.monitoring.yml up -d

# 3. Start Spark jobs (in separate terminals)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/streamingJobs/runZoneMetricsJob.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/streamingJobs/runPaymentMetricsJob.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/streamingJobs/runVendorMetricsJob.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/streamingJobs/runTrafficMetricsJob.py

# 4. Start data producer
cd producers/nycTaxiReplayProducer
python runProducerTest.py  # For testing with 1000 events
# or
python runProducerFull.py  # For full dataset processing
```

## 📊 Accessing the Dashboards

Once everything is running, you can access:

- **Grafana Dashboards**: http://localhost:3001 (admin/admin123)
- **Prometheus Metrics**: http://localhost:9091
- **Kafka UI**: http://localhost:8080
- **Node Exporter**: http://localhost:9100

## 🔧 Key Commands

### Data Processing

```bash
# Test the pipeline with 1000 events
cd producers/nycTaxiReplayProducer
python runProducerTest.py

# Process the full dataset
python runProducerFull.py

# Save analytics results
cd spark/config/results
python saveResults.py

# Analyze the results
python analyzeResults.py
```

### Service Management

```bash
# Start individual services
./kafka/startKafka.sh
./monitoring/startMonitoring.sh

# Clean up everything
./spark/config/cleanup.sh

# Check running processes
ps aux | grep spark
ps aux | grep kafka
```

### Docker Operations

```bash
# Build the application
docker build -t nyc-taxi-pipeline .

# Run with docker-compose
docker-compose up -d

# Access the container
docker-compose exec nyc-taxi-pipeline bash

# View logs
docker-compose logs -f nyc-taxi-pipeline
```

## 📈 What You'll See

### Real-Time Analytics

The pipeline generates several types of analytics:

**Zone Metrics** - Trip patterns by pickup/dropoff locations
- Trip counts per zone
- Revenue by location
- Average trip distances and durations

**Payment Metrics** - Payment method analysis
- Credit card vs cash usage
- Payment patterns over time
- Average transaction amounts

**Vendor Metrics** - Taxi company performance
- Vendor comparison
- Trip volume by company
- Performance metrics

**Traffic Metrics** - Route and traffic analysis
- Popular routes
- Traffic patterns
- Pickup/dropoff hotspots

### Monitoring Dashboards

The Grafana dashboards show:
- System resource usage (CPU, memory, disk)
- Kafka producer performance
- Pipeline health status
- Real-time metrics

## 🔄 Data Flow

1. **Data Ingestion**: Parquet files are read and transformed into streaming events
2. **Streaming**: Events flow through Kafka topics
3. **Processing**: Spark processes events in real-time windows
4. **Analytics**: Aggregated metrics are generated and stored
5. **Visualization**: Dashboards display live analytics

## Current Status

This project is currently in active development. We've built a solid foundation with:

- Real-time streaming pipeline  
- Kafka-based message processing  
- Spark streaming analytics  
- Live monitoring dashboards  
- Docker containerization  

### What's Coming Next

🔄 **Cloud Deployment** - Moving to AWS/GCP for production scale  
🔄 **Data Warehouse** - Integrating with Redshift for analytics storage  
🔄 **Advanced Dashboards** - More sophisticated visualization and alerting  

## 🏃‍♂️ Running the Pipeline

### Quick Test Run

Want to see everything in action quickly? Run this:

```bash
# Start infrastructure
./startPipeline.sh

# In another terminal, start Spark jobs
for job in zoneMetrics paymentMetrics vendorMetrics trafficMetrics; do
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 spark/streamingJobs/run${job^}Job.py &
done

# Start producer
cd producers/nycTaxiReplayProducer
python runProducerTest.py

# Check results
cd spark/config/results
python analyzeResults.py
```

### Full Dataset Processing

For the complete experience:

```bash
# Start everything
./startPipeline.sh

# Process full dataset (this will take a while)
cd producers/nycTaxiReplayProducer
python runProducerFull.py

# Monitor progress in Grafana
# Access http://localhost:3001
```

## 🧪 Testing and Validation

The project includes comprehensive testing:

```bash
# Test data quality
cd spark/config/results
python analyzeResults.py

# Validate schema
cd kafka/schemas
python -c "import json; json.load(open('nycTaxiEventSchema.json'))"

# Check Kafka topics
docker exec nycTaxiKafkaBroker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## 🔍 Troubleshooting

### Common Issues

**Spark jobs not starting**: Check Java installation and SPARK_HOME
```bash
echo $JAVA_HOME
echo $SPARK_HOME
```

**Kafka connection issues**: Verify Kafka is running
```bash
docker ps | grep kafka
```

**Port conflicts**: Check if ports 8080, 9091, 3001 are available
```bash
netstat -tulpn | grep -E ':(8080|9091|3001)'
```

### Logs and Debugging

```bash
# View Spark job logs
tail -f /tmp/zone_metrics_job.log

# Check Kafka logs
docker logs nycTaxiKafkaBroker

# Monitor system resources
htop
```

## What We Built

This NYC Taxi Real-Time Analytics Pipeline includes:

- **Data Streaming**: Converts historical parquet data into real-time events using Kafka
- **Real-time Processing**: Spark streaming jobs that analyze taxi trips as they happen
- **Analytics Generation**: Four different metric types (zone, payment, vendor, traffic)
- **Monitoring Stack**: Prometheus for metrics collection and Grafana for visualization
- **Containerized Setup**: Docker-compose orchestration for easy deployment
- **Data Quality**: Schema validation and result analysis tools

The pipeline processes taxi trip data, generates analytics in real-time, and provides live dashboards to monitor the system and data flow.

---

*Ready to run? Start with `./startPipeline.sh` and explore the real-time analytics!*
