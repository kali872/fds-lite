import json
import logging
import os
import signal
import time

from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition

from .broker import ensure_topic
from .config import bootstrap, topic
from .contracts import InvalidTransaction
from .engine import Engine, reject
from .health import beat
from .model import Detector
from .storage import model_path

LOG = logging.getLogger('fds.worker')


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    logging.getLogger('kafka').setLevel(logging.WARNING)
    ensure_topic()
    engine = Engine(Detector(model_path()))
    consumer = KafkaConsumer(topic(), bootstrap_servers=bootstrap(),
        group_id=os.getenv('KAFKA_GROUP_ID', 'fds-detectors-v1'),
        enable_auto_commit=False, auto_offset_reset='earliest', max_poll_records=1,
        max_poll_interval_ms=300000, session_timeout_ms=15000)
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    LOG.info('Worker ready; model=%s synthetic_demo=%s', engine.detector.metadata['model_version'],
             engine.detector.metadata['synthetic_demo_only'])
    try:
        while running:
            beat('worker')
            batch = consumer.poll(timeout_ms=1000, max_records=1)
            for partition, messages in batch.items():
                for message in messages:
                    try:
                        if not isinstance(message.value, bytes):
                            raise InvalidTransaction('empty_message')
                        try:
                            obj = json.loads(message.value)
                        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                            raise InvalidTransaction('invalid_json') from exc
                        if not isinstance(obj, dict):
                            raise InvalidTransaction('message_must_be_object')
                        if message.key != str(obj.get('sender_account_id', '')).encode():
                            raise InvalidTransaction('message_key_sender_mismatch')
                        result, duplicate = engine.process(obj)
                        LOG.info('transaction=%s decision=%s duplicate=%s', result['transaction_id'],
                                 'REVIEW' if result['final_flag'] else 'PASS', duplicate)
                    except InvalidTransaction:
                        # Invalid messages are durably quarantined before their offset is committed.
                        reject(message.topic, message.partition, message.offset, message.value,
                               'invalid_contract_conflict_or_late_step')
                        LOG.warning('Rejected topic=%s partition=%s offset=%s',
                                    message.topic, message.partition, message.offset)
                    except Exception as exc:
                        # No credentials or input payloads in error logs. Never skip transient failures.
                        LOG.warning('Transient processing error %s; retrying same offset', type(exc).__name__)
                        consumer.seek(partition, message.offset)
                        time.sleep(2)
                        continue
                    tp = TopicPartition(message.topic, message.partition)
                    consumer.commit({tp: OffsetAndMetadata(message.offset+1, '')})
    finally:
        consumer.close(autocommit=False)


if __name__ == '__main__':
    main()
