#!/usr/bin/env python3
"""
Run NYC Taxi replay producer in FULL mode (all events @ 10/sec)
"""
import os

# Set environment variables BEFORE importing config
os.environ['MAX_EVENTS'] = '0'  # 0 = process all events (no limit)
os.environ['EVENTS_PER_SECOND'] = '10'
os.environ['LOG_LEVEL'] = 'INFO'

from nycTaxiReplayProducer import NycTaxiReplayProducer
from nycTaxiProducerConfig import NycTaxiProducerConfig


def main() -> None:
    producer = NycTaxiReplayProducer(NycTaxiProducerConfig())
    producer.initialize()
    try:
        producer.replayData()
    finally:
        producer.close()


if __name__ == "__main__":
    print("Running Producer in FULL mode")
    main()


