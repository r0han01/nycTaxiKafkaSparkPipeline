"""
NYC Taxi Streaming Pipeline - Producer Configuration
Professional configuration management for taxi replay producer
"""
import os
from typing import Dict, Any

class NycTaxiProducerConfig:
    """Configuration settings for the NYC taxi replay producer"""
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'nycTaxiEvents')
    KAFKA_DLQ_TOPIC = os.getenv('KAFKA_DLQ_TOPIC', 'nycTaxiEventsDlq')
    
    # Producer Settings
    BATCH_SIZE = int(os.getenv('BATCH_SIZE', '100'))
    LINGER_MS = int(os.getenv('LINGER_MS', '100'))
    COMPRESSION_TYPE = os.getenv('COMPRESSION_TYPE', 'lz4')
    ACKS = os.getenv('ACKS', 'all')
    RETRIES = int(os.getenv('RETRIES', '3'))
    ENABLE_IDEMPOTENCE = os.getenv('ENABLE_IDEMPOTENCE', 'true').lower() == 'true'
    
    # Data Source
    PARQUET_FILE_PATH = os.getenv('PARQUET_FILE_PATH', 
                                 '/home/r0han/personalProjects/nycProject/Data/yellow_tripdata_2025-08.parquet')
    
    # Replay Settings
    REPLAY_SPEED_MULTIPLIER = float(os.getenv('REPLAY_SPEED_MULTIPLIER', '1.0'))
    EVENTS_PER_SECOND = int(os.getenv('EVENTS_PER_SECOND', '10'))
    MAX_EVENTS = int(os.getenv('MAX_EVENTS', '1000'))
    
    # Schema Settings
    SCHEMA_FILE_PATH = os.getenv('SCHEMA_FILE_PATH', 
                                '/home/r0han/personalProjects/nycTaxiStreamingPipeline/kafka/schemas/nycTaxiEventSchema.json')
    
    # Monitoring
    METRICS_ENABLED = os.getenv('METRICS_ENABLED', 'true').lower() == 'true'
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
    
    @classmethod
    def getKafkaProducerConfig(cls) -> Dict[str, Any]:
        """Get Kafka producer configuration"""
        return {
            'bootstrap_servers': cls.KAFKA_BOOTSTRAP_SERVERS,
            'batch_size': cls.BATCH_SIZE,
            'linger_ms': cls.LINGER_MS,
            'compression_type': cls.COMPRESSION_TYPE,
            'acks': cls.ACKS,
            'retries': cls.RETRIES,
            'value_serializer': lambda v: v.encode('utf-8') if isinstance(v, str) else v,
            'key_serializer': lambda k: k.encode('utf-8') if isinstance(k, str) else k,
        }
    
    @classmethod
    def getReplayConfig(cls) -> Dict[str, Any]:
        """Get replay configuration"""
        return {
            'speed_multiplier': cls.REPLAY_SPEED_MULTIPLIER,
            'events_per_second': cls.EVENTS_PER_SECOND,
            'max_events': cls.MAX_EVENTS,
        }
