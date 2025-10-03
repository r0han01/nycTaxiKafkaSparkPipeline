# NYC Taxi Streaming Pipeline - Multi-Stage Dockerfile
# This Dockerfile creates a comprehensive environment for the entire pipeline

# Stage 1: Base Python Environment
FROM python:3.11-slim as base

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Install system dependencies
RUN apt-get update && apt-get install -y \
    openjdk-11-jdk \
    wget \
    curl \
    git \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Set Java environment
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Stage 2: Spark Setup
FROM base as spark-setup

# Install Apache Spark
ENV SPARK_VERSION=3.5.0
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

RUN wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && mv spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} ${SPARK_HOME} \
    && rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

# Stage 3: Python Dependencies
FROM spark-setup as python-deps

# Create application directory
WORKDIR /app

# Copy requirements and install Python dependencies
COPY producers/nycTaxiReplayProducer/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Install additional dependencies for the entire project
RUN pip install --no-cache-dir \
    pyspark \
    findspark \
    psutil \
    requests

# Stage 4: Application Setup
FROM python-deps as app

# Create necessary directories
RUN mkdir -p /app/data \
    /app/logs \
    /app/checkpoints \
    /app/results \
    /app/config \
    /app/scripts

# Copy application code
COPY . /app/

# Copy and make scripts executable
COPY kafka/startKafka.sh /app/scripts/startKafka.sh
COPY kafka/createTopics.sh /app/scripts/createTopics.sh
COPY monitoring/startMonitoring.sh /app/scripts/startMonitoring.sh
COPY spark/config/cleanup.sh /app/scripts/cleanup.sh

RUN chmod +x /app/scripts/*.sh

# Set working directory
WORKDIR /app

# Create non-root user for security
RUN useradd -m -u 1000 nyctaxi && \
    chown -R nyctaxi:nyctaxi /app

USER nyctaxi

# Expose ports
EXPOSE 8080 8081 8082 9090 9091 9092 3000 3001 9100

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Default command (can be overridden)
CMD ["bash", "-c", "echo 'NYC Taxi Streaming Pipeline container is ready. Use docker-compose to start services.'"]

# Stage 5: Development Environment (Optional)
FROM app as dev

USER root

# Install development tools
RUN apt-get update && apt-get install -y \
    vim \
    nano \
    htop \
    net-tools \
    && rm -rf /var/lib/apt/lists/*

# Install additional development dependencies
RUN pip install --no-cache-dir \
    jupyter \
    notebook \
    ipython

USER nyctaxi

# Development entrypoint
CMD ["jupyter", "notebook", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root"]
