#!/usr/bin/env python3
"""
Run NYC Taxi replay producer in FAST mode (1000 events @ 50/sec)
"""
import os
from nycTaxiReplayProducer import NycTaxiReplayProducer
from nycTaxiProducerConfig import NycTaxiProducerConfig


def main() -> None:
    os.environ['MAX_EVENTS'] = '1000'
    os.environ['EVENTS_PER_SECOND'] = '50'
    os.environ['LOG_LEVEL'] = 'WARNING'

    producer = NycTaxiReplayProducer(NycTaxiProducerConfig())
    producer.initialize()
    try:
        producer.replayData()
    finally:
        producer.close()


if __name__ == "__main__":
    print("Running Producer in FAST mode")
    main()


