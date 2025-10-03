"""
NYC Taxi Streaming Pipeline - Main Producer Application
Professional taxi replay producer for streaming pipeline
"""

import json
import time
import logging
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError
from tqdm import tqdm
import structlog

from nycTaxiProducerConfig import NycTaxiProducerConfig
from nycTaxiDataTransformer import NycTaxiDataTransformer

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()

class NycTaxiReplayProducer:
    """NYC Taxi Replay Producer for streaming pipeline"""
    
    def __init__(self, config: NycTaxiProducerConfig):
        self.config = config
        self.schema = None
        self.producer = None
        self.df = None
        self.sentCount = 0
        self.failedCount = 0
        self.startTime = None
        
    def initialize(self):
        """Initialize producer components"""
        logger.info("Initializing NYC Taxi Replay Producer")
        
        # Load JSON schema
        self.schema = NycTaxiDataTransformer.loadJsonSchema(self.config.SCHEMA_FILE_PATH)
        logger.info("Loaded JSON schema", schemaFields=len(self.schema.get('properties', {})))
        
        # Initialize Kafka producer
        self.producer = KafkaProducer(**self.config.getKafkaProducerConfig())
        logger.info("Connected to Kafka", bootstrapServers=self.config.KAFKA_BOOTSTRAP_SERVERS)
        
        # Load parquet data
        self._loadParquetData()
        
        logger.info("Producer initialized successfully")
    
    def _loadParquetData(self):
        """Load and prepare parquet data"""
        logger.info("Loading parquet data", filePath=self.config.PARQUET_FILE_PATH)
        
        try:
            # Load parquet file
            self.df = pd.read_parquet(self.config.PARQUET_FILE_PATH)
            logger.info("Loaded parquet data", 
                       totalRows=len(self.df), 
                       columns=list(self.df.columns))
            
            # Limit data for testing if specified (0 means no limit)
            if self.config.MAX_EVENTS and self.config.MAX_EVENTS > 0 and len(self.df) > self.config.MAX_EVENTS:
                self.df = self.df.head(self.config.MAX_EVENTS)
                logger.info("Limited data for testing", maxEvents=self.config.MAX_EVENTS)
            
            # Convert datetime columns
            datetimeColumns = ['tpep_pickup_datetime', 'tpep_dropoff_datetime']
            for col in datetimeColumns:
                if col in self.df.columns:
                    self.df[col] = pd.to_datetime(self.df[col], errors='coerce')
            
            logger.info("Data preparation complete")
            
        except Exception as e:
            logger.error("Failed to load parquet data", error=str(e))
            raise
    
    def transformRowToEvent(self, row: pd.Series) -> Optional[Dict[str, Any]]:
        """Transform a parquet row to a Kafka event"""
        try:
            # Handle missing values
            rowClean = NycTaxiDataTransformer.handleMissingValues(row)
            
            # Calculate trip duration
            pickupTime = rowClean.get('tpep_pickup_datetime')
            dropoffTime = rowClean.get('tpep_dropoff_datetime')
            tripDuration = NycTaxiDataTransformer.calculateTripDuration(pickupTime, dropoffTime)
            
            # Build event according to schema
            event = {
                # Required fields
                "eventTime": NycTaxiDataTransformer.formatDateTimeToIso(pickupTime),
                "pickupLocationId": NycTaxiDataTransformer.safeConvertToInt(rowClean.get('PULocationID')),
                "dropoffLocationId": NycTaxiDataTransformer.safeConvertToInt(rowClean.get('DOLocationID')),
                "tripDistance": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('trip_distance')),
                "fareAmount": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('fare_amount')),
                "tipAmount": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('tip_amount')),
                "totalAmount": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('total_amount')),
                "paymentType": NycTaxiDataTransformer.safeConvertToInt(rowClean.get('payment_type')),
                "vendorId": NycTaxiDataTransformer.safeConvertToInt(rowClean.get('VendorID')),
                "tollsAmount": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('tolls_amount')),
                "mtaTax": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('mta_tax')),
                "extra": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('extra')),
                "improvementSurcharge": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('improvement_surcharge')),
                "cbdCongestionFee": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('cbd_congestion_fee')),
                
                # Optional fields
                "passengerCount": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('passenger_count')),
                "congestionSurcharge": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('congestion_surcharge')),
                "rateCodeID": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('RatecodeID')),
                "storeAndFwdFlag": rowClean.get('store_and_fwd_flag'),
                "airportFee": NycTaxiDataTransformer.safeConvertToFloat(rowClean.get('Airport_fee')),
                "tripDuration": tripDuration
            }
            
            # Remove None values for cleaner JSON
            event = {k: v for k, v in event.items() if v is not None}
            
            return event
            
        except Exception as e:
            logger.error("Failed to transform row", error=str(e), rowIndex=row.name)
            return None
    
    def sendEventToKafka(self, event: Dict[str, Any]) -> bool:
        """Send event to Kafka topic"""
        try:
            # Validate against schema
            if not NycTaxiDataTransformer.validateEventAgainstSchema(event, self.schema):
                logger.warning("Event failed schema validation", event=event)
                return False
            
            # Create event key for partitioning
            eventKey = NycTaxiDataTransformer.createEventKey(event)
            
            # Serialize event to JSON
            eventJson = json.dumps(event, default=str)
            
            # Send to Kafka
            future = self.producer.send(
                topic=self.config.KAFKA_TOPIC,
                key=eventKey,
                value=eventJson
            )
            
            # Wait for confirmation
            recordMetadata = future.get(timeout=10)
            
            self.sentCount += 1
            logger.debug("Event sent to Kafka", 
                        topic=recordMetadata.topic,
                        partition=recordMetadata.partition,
                        offset=recordMetadata.offset)
            
            return True
            
        except KafkaError as e:
            logger.error("Kafka error sending event", error=str(e))
            self.failedCount += 1
            return False
        except Exception as e:
            logger.error("Unexpected error sending event", error=str(e))
            self.failedCount += 1
            return False
    
    def replayData(self):
        """Replay historical data as real-time events"""
        logger.info("Starting data replay", 
                   totalEvents=len(self.df),
                   eventsPerSecond=self.config.EVENTS_PER_SECOND)
        
        self.startTime = datetime.now()
        
        # Calculate delay between events
        delayBetweenEvents = 1.0 / self.config.EVENTS_PER_SECOND
        
        # Process each row
        for index, row in tqdm(self.df.iterrows(), total=len(self.df), desc="Replaying taxi trips"):
            try:
                # Transform row to event
                event = self.transformRowToEvent(row)
                
                if event:
                    # Send to Kafka
                    success = self.sendEventToKafka(event)
                    
                    if success:
                        # Log progress every 100 events
                        if self.sentCount % 100 == 0:
                            logger.info("Progress update", 
                                       sent=self.sentCount, 
                                       failed=self.failedCount)
                
                # Rate limiting
                time.sleep(delayBetweenEvents)
                
            except KeyboardInterrupt:
                logger.info("Replay interrupted by user")
                break
            except Exception as e:
                logger.error("Error processing row", error=str(e), rowIndex=index)
                self.failedCount += 1
                continue
        
        # Log final statistics
        NycTaxiDataTransformer.logProducerStats(self.sentCount, self.failedCount, self.startTime)
        logger.info("Replay completed")
    
    def close(self):
        """Close producer and cleanup resources"""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("Kafka producer closed")

def main():
    """Main entry point"""
    try:
        # Initialize producer
        producer = NycTaxiReplayProducer(NycTaxiProducerConfig())
        producer.initialize()
        
        # Start replay
        producer.replayData()
        
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error("Fatal error", error=str(e))
        raise
    finally:
        if 'producer' in locals():
            producer.close()
