#!/usr/bin/env python3
"""
Run NYC Taxi replay producer in TEST mode (100 events @ 5/sec)
"""
import os
from nycTaxiReplayProducer import NycTaxiReplayProducer
from nycTaxiProducerConfig import NycTaxiProducerConfig


def main() -> None:
    os.environ['MAX_EVENTS'] = '100'
    os.environ['EVENTS_PER_SECOND'] = '5'
    os.environ['LOG_LEVEL'] = 'INFO'

    producer = NycTaxiReplayProducer(NycTaxiProducerConfig())
    producer.initialize()
    try:
        producer.replayData()
    finally:
        producer.close()


if __name__ == "__main__":
    print("Running Producer in TEST mode")
    main()


