"""
Simple Kafka file sink: writes messages from topics to JSONL files under output/
"""
import os
import json
import time
from datetime import datetime
from kafka import KafkaConsumer


OUTPUT_DIR = os.environ.get('KAFKA_FILE_SINK_OUT', '/home/r0han/personalProjects/nycTaxiStreamingPipeline/output')
BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
GROUP_ID = os.environ.get('KAFKA_FILE_SINK_GROUP', f'file_sink_{int(time.time())}')
TOPICS = os.environ.get('KAFKA_FILE_SINK_TOPICS', 'nycTaxiEvents,zoneMetrics,paymentMetrics,vendorMetrics,trafficMetrics')
AUTO_OFFSET_RESET = os.environ.get('KAFKA_FILE_SINK_OFFSET', 'earliest')  # earliest|latest
MAX_MESSAGES = int(os.environ.get('KAFKA_FILE_SINK_MAX_MESSAGES', '0'))  # 0 = unlimited


def ensure_dir(path: str) -> None:
    if not os.path.isdir(path):
        os.makedirs(path, exist_ok=True)


def open_writers(base_dir: str, topics: list):
    writers = {}
    for t in topics:
        topic_dir = os.path.join(base_dir, t)
        ensure_dir(topic_dir)
        # daily-rotated file name
        fname = os.path.join(topic_dir, f"{datetime.utcnow().strftime('%Y-%m-%d')}.jsonl")
        writers[t] = open(fname, 'a', buffering=1)
    return writers


def close_writers(writers: dict):
    for f in writers.values():
        try:
            f.close()
        except Exception:
            pass


def main() -> None:
    ensure_dir(OUTPUT_DIR)
    topics = [t.strip() for t in TOPICS.split(',') if t.strip()]
    writers = open_writers(OUTPUT_DIR, topics)

    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset=AUTO_OFFSET_RESET,
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None,
        consumer_timeout_ms=1000,
    )

    try:
        print(f"[fileSinkConsumer] Connected to {BOOTSTRAP}. Writing to {OUTPUT_DIR}")
        total = 0
        while True:
            polled = 0
            for msg in consumer:
                polled += 1
                payload = msg.value
                # fallback for non-JSON producers
                if payload is None:
                    try:
                        payload = json.loads(msg.value)
                    except Exception:
                        payload = {'raw': msg.value.decode('utf-8', errors='ignore') if msg.value else None}
                payload['_meta'] = {
                    'topic': msg.topic,
                    'partition': msg.partition,
                    'offset': msg.offset,
                    'ts': datetime.utcnow().isoformat() + 'Z'
                }
                json.dump(payload, writers[msg.topic])
                writers[msg.topic].write('\n')
                total += 1

                if MAX_MESSAGES > 0 and total >= MAX_MESSAGES:
                    print(f"[fileSinkConsumer] Reached MAX_MESSAGES={MAX_MESSAGES}, exiting.")
                    return

            if polled == 0:
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        close_writers(writers)


if __name__ == '__main__':
    main()


