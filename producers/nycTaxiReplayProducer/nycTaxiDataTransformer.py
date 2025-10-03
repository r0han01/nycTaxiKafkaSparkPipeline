"""
NYC Taxi Streaming Pipeline - Data Transformation Utilities
Professional data transformation and validation utilities
"""
import json
import pandas as pd
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import jsonschema
from jsonschema import validate

class NycTaxiDataTransformer:
    """Data transformation utilities for NYC taxi events"""
    
    @staticmethod
    def loadJsonSchema(schemaPath: str) -> Dict[str, Any]:
        """Load JSON schema from file"""
        try:
            with open(schemaPath, 'r') as f:
                schema = json.load(f)
            return schema
        except FileNotFoundError:
            raise FileNotFoundError(f"Schema file not found: {schemaPath}")
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON in schema file: {e}")

    @staticmethod
    def validateEventAgainstSchema(event: Dict[str, Any], schema: Dict[str, Any]) -> bool:
        """Validate event against JSON schema"""
        try:
            validate(instance=event, schema=schema)
            return True
        except jsonschema.exceptions.ValidationError as e:
            print(f"Schema validation error: {e}")
            return False

    @staticmethod
    def calculateTripDuration(pickupTime: datetime, dropoffTime: datetime) -> float:
        """Calculate trip duration in minutes"""
        if pd.isna(pickupTime) or pd.isna(dropoffTime):
            return 0.0
        
        duration = (dropoffTime - pickupTime).total_seconds() / 60.0
        return max(0.0, duration)

    @staticmethod
    def safeConvertToFloat(value: Any) -> Optional[float]:
        """Safely convert value to float, handling NaN and None"""
        if pd.isna(value) or value is None:
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            return None

    @staticmethod
    def safeConvertToInt(value: Any) -> Optional[int]:
        """Safely convert value to int, handling NaN and None"""
        if pd.isna(value) or value is None:
            return None
        try:
            return int(value)
        except (ValueError, TypeError):
            return None

    @staticmethod
    def formatDateTimeToIso(dt: Any) -> str:
        """Convert datetime to ISO format string"""
        if pd.isna(dt) or dt is None:
            return None
        
        if isinstance(dt, str):
            try:
                dt = pd.to_datetime(dt)
            except:
                return None
        
        if isinstance(dt, pd.Timestamp):
            dt = dt.to_pydatetime()
        
        if isinstance(dt, datetime):
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.isoformat()
        
        return None

    @staticmethod
    def createEventKey(event: Dict[str, Any]) -> str:
        """Create a unique key for the event"""
        timestamp = event.get('eventTime', '')
        puLocation = event.get('pickupLocationId', '')
        return f"{timestamp}_{puLocation}"

    @staticmethod
    def handleMissingValues(row: pd.Series) -> Dict[str, Any]:
        """Handle missing values in the data row"""
        return {k: None if pd.isna(v) else v for k, v in row.items()}

    @staticmethod
    def logProducerStats(sentCount: int, failedCount: int, startTime: datetime):
        """Log producer statistics"""
        elapsed = (datetime.now() - startTime).total_seconds()
        rate = sentCount / elapsed if elapsed > 0 else 0
        
        print(f"Sent: {sentCount:,} events")
        print(f"Failed: {failedCount:,} events")
        print(f"Elapsed: {elapsed:.2f} seconds")
        print(f"Rate: {rate:.2f} events/second")
