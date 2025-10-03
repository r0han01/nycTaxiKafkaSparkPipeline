"""
NYC Taxi Streaming Pipeline - Producer Test Suite
Professional test suite for taxi replay producer
"""

import unittest
import pandas as pd
from datetime import datetime, timezone
from unittest.mock import Mock, patch
import sys
import os

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from nycTaxiProducerConfig import NycTaxiProducerConfig
from nycTaxiDataTransformer import NycTaxiDataTransformer
from nycTaxiReplayProducer import NycTaxiReplayProducer

class TestNycTaxiDataTransformer(unittest.TestCase):
    """Test cases for data transformation utilities"""
    
    def setUp(self):
        """Set up test fixtures"""
        self.sampleRow = pd.Series({
            'VendorID': 2,
            'tpep_pickup_datetime': '2025-08-01 10:30:00',
            'tpep_dropoff_datetime': '2025-08-01 10:48:00',
            'PULocationID': 132,
            'DOLocationID': 228,
            'trip_distance': 3.12,
            'fare_amount': 21.53,
            'tip_amount': 0.0,
            'total_amount': 23.03,
            'payment_type': 1,
            'tolls_amount': 0.0,
            'mta_tax': 0.5,
            'extra': 0.0,
            'improvement_surcharge': 1.0,
            'cbd_congestion_fee': 0.75
        })
    
    def testCalculateTripDuration(self):
        """Test trip duration calculation"""
        pickup = datetime(2025, 8, 1, 10, 30, 0)
        dropoff = datetime(2025, 8, 1, 10, 48, 0)
        duration = NycTaxiDataTransformer.calculateTripDuration(pickup, dropoff)
        self.assertEqual(duration, 18.0)
    
    def testSafeConvertToFloat(self):
        """Test safe float conversion"""
        self.assertEqual(NycTaxiDataTransformer.safeConvertToFloat(3.14), 3.14)
        self.assertEqual(NycTaxiDataTransformer.safeConvertToFloat("3.14"), 3.14)
        self.assertIsNone(NycTaxiDataTransformer.safeConvertToFloat(None))
        self.assertIsNone(NycTaxiDataTransformer.safeConvertToFloat("invalid"))
    
    def testSafeConvertToInt(self):
        """Test safe int conversion"""
        self.assertEqual(NycTaxiDataTransformer.safeConvertToInt(42), 42)
        self.assertEqual(NycTaxiDataTransformer.safeConvertToInt("42"), 42)
        self.assertIsNone(NycTaxiDataTransformer.safeConvertToInt(None))
        self.assertIsNone(NycTaxiDataTransformer.safeConvertToInt("invalid"))
    
    def testFormatDateTimeToIso(self):
        """Test datetime to ISO format conversion"""
        dt = datetime(2025, 8, 1, 10, 30, 0, tzinfo=timezone.utc)
        iso = NycTaxiDataTransformer.formatDateTimeToIso(dt)
        self.assertEqual(iso, "2025-08-01T10:30:00+00:00")
    
    def testCreateEventKey(self):
        """Test event key creation"""
        event = {
            'eventTime': '2025-08-01T10:30:00Z',
            'puLocationId': 132
        }
        key = NycTaxiDataTransformer.createEventKey(event)
        self.assertEqual(key, "2025-08-01T10:30:00Z_132")
    
    def testHandleMissingValues(self):
        """Test missing value handling"""
        row = pd.Series({'a': 1, 'b': None, 'c': float('nan')})
        result = NycTaxiDataTransformer.handleMissingValues(row)
        self.assertEqual(result['a'], 1)
        self.assertIsNone(result['b'])
        self.assertIsNone(result['c'])

class TestNycTaxiProducerConfig(unittest.TestCase):
    """Test cases for producer configuration"""
    
    def testGetKafkaProducerConfig(self):
        """Test Kafka producer configuration"""
        config = NycTaxiProducerConfig()
        kafkaConfig = config.getKafkaProducerConfig()
        
        self.assertIn('bootstrap_servers', kafkaConfig)
        self.assertIn('batch_size', kafkaConfig)
        self.assertIn('compression_type', kafkaConfig)
        self.assertEqual(kafkaConfig['acks'], 'all')
    
    def testGetReplayConfig(self):
        """Test replay configuration"""
        config = NycTaxiProducerConfig()
        replayConfig = config.getReplayConfig()
        
        self.assertIn('speed_multiplier', replayConfig)
        self.assertIn('events_per_second', replayConfig)
        self.assertIn('max_events', replayConfig)

class TestNycTaxiReplayProducer(unittest.TestCase):
    """Test cases for main producer"""
    
    def setUp(self):
        """Set up test fixtures"""
        self.config = NycTaxiProducerConfig()
        self.producer = NycTaxiReplayProducer(self.config)
    
    @patch('pandas.read_parquet')
    def testLoadParquetData(self, mockReadParquet):
        """Test parquet data loading"""
        # Mock parquet data
        mockDf = pd.DataFrame({
            'VendorID': [1, 2],
            'tpep_pickup_datetime': ['2025-08-01 10:30:00', '2025-08-01 11:00:00'],
            'PULocationID': [132, 145],
            'DOLocationID': [228, 200],
            'trip_distance': [3.12, 2.5],
            'fare_amount': [21.53, 18.75],
            'tip_amount': [0.0, 2.0],
            'total_amount': [23.03, 20.75],
            'payment_type': [1, 1]
        })
        mockReadParquet.return_value = mockDf
        
        # Test loading
        self.producer._loadParquetData()
        
        self.assertIsNotNone(self.producer.df)
        self.assertEqual(len(self.producer.df), 2)
        mockReadParquet.assert_called_once()
    
    def testTransformRowToEvent(self):
        """Test row to event transformation"""
        # Create sample row
        row = pd.Series({
            'VendorID': 2,
            'tpep_pickup_datetime': pd.to_datetime('2025-08-01 10:30:00'),
            'tpep_dropoff_datetime': pd.to_datetime('2025-08-01 10:48:00'),
            'PULocationID': 132,
            'DOLocationID': 228,
            'trip_distance': 3.12,
            'fare_amount': 21.53,
            'tip_amount': 0.0,
            'total_amount': 23.03,
            'payment_type': 1,
            'tolls_amount': 0.0,
            'mta_tax': 0.5,
            'extra': 0.0,
            'improvement_surcharge': 1.0,
            'cbd_congestion_fee': 0.75
        })
        
        # Transform row
        event = self.producer.transformRowToEvent(row)
        
        self.assertIsNotNone(event)
        self.assertEqual(event['puLocationId'], 132)
        self.assertEqual(event['doLocationId'], 228)
        self.assertEqual(event['tripDistance'], 3.12)
        self.assertEqual(event['tripDuration'], 18.0)

class TestIntegration(unittest.TestCase):
    """Integration test cases"""
    
    @patch('kafka.KafkaProducer')
    def testProducerInitialization(self, mockKafkaProducer):
        """Test producer initialization"""
        config = NycTaxiProducerConfig()
        producer = NycTaxiReplayProducer(config)
        
        # Mock schema loading
        with patch.object(NycTaxiDataTransformer, 'loadJsonSchema') as mockLoadSchema:
            mockLoadSchema.return_value = {'properties': {}}
            
            # Mock parquet loading
            with patch.object(producer, '_loadParquetData'):
                producer.initialize()
                
                self.assertIsNotNone(producer.schema)
                self.assertIsNotNone(producer.producer)

if __name__ == '__main__':
    # Run tests
    unittest.main(verbosity=2)
