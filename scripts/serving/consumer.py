"""One group for all API replicas; commit only the successfully projected offset."""
import json
import logging
import os
import signal

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from redis import Redis

from .projection import project
from scripts.transform.contract_engine import validate_record

log = logging.getLogger(__name__)


def project_message(cache, consumer, msg, **options):
    payload, valid = validate_record(msg.value.decode('utf-8'))
    if not valid:
        raise ValueError(f'Invalid canonical event at {msg.topic}/{msg.partition}/{msg.offset}')
    project(cache, json.loads(payload), **options)
    consumer.commit({TopicPartition(msg.topic, msg.partition):
                     OffsetAndMetadata(msg.offset + 1, '', getattr(msg, 'leader_epoch', -1))})


def main():
    logging.basicConfig(level=logging.INFO)
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    cache = Redis.from_url(os.environ['REDIS_URL'], socket_timeout=5, socket_connect_timeout=5)
    consumer = KafkaConsumer(
        'hot-violence-alerts-valid', 'hot-violence-frames-uploaded',
        bootstrap_servers=os.environ['KAFKA_BROKER'],
        group_id=os.getenv('SERVING_GROUP_ID', 'application-serving-v1'),
        auto_offset_reset='earliest', enable_auto_commit=False,
        max_poll_records=100, consumer_timeout_ms=1000,
        security_protocol=os.getenv('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT'),
    )
    try:
        while running:
            for msg in consumer:
                if not running:
                    break
                project_message(cache, consumer, msg,
                    namespace=os.getenv('SERVING_NAMESPACE', 'serving:v1'),
                    ttl=int(os.getenv('SERVING_TTL_SECONDS', '86400')),
                    max_events=int(os.getenv('SERVING_EVENTS_PER_CAMERA', '500')))

    finally:
        consumer.close()
        cache.close()


if __name__ == '__main__':
    main()
