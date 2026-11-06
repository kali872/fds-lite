import argparse
import csv
import hashlib
import json
import time
from pathlib import Path

from kafka import KafkaProducer

from .broker import ensure_topic
from .config import bootstrap, topic
from .contracts import from_csv


def replay(path, limit=500, rate=100, dataset_id=None, namespace=None):
    if limit < 1 or rate < 0:
        raise ValueError('limit must be positive, rate must be non-negative')
    path = Path(path)
    if dataset_id is None:
        h = hashlib.sha256()
        with path.open('rb') as f:
            for chunk in iter(lambda: f.read(1024*1024), b''):
                h.update(chunk)
        dataset_id = 'csv-' + h.hexdigest()[:16]
    ensure_topic()
    producer = KafkaProducer(bootstrap_servers=bootstrap(), acks='all', retries=5,
                             max_in_flight_requests_per_connection=1)
    count, last_step = 0, 0
    try:
        with path.open(newline='') as f:
            for number, row in enumerate(csv.DictReader(f), 1):
                tx = from_csv(row, dataset_id, number)
                if namespace:
                    # A separate account namespace is only for isolated benchmark runs.
                    from .contracts import Transaction
                    tx = Transaction.parse({**tx.json(),
                        'sender_account_id': f'{namespace}.{tx.sender_account_id}',
                        'receiver_account_id': f'{namespace}.{tx.receiver_account_id}'})
                if tx.step < last_step:
                    raise ValueError('CSV must be in step order')
                last_step = tx.step
                producer.send(topic(), key=tx.sender_account_id.encode(),
                              value=json.dumps(tx.json()).encode()).get(timeout=30)
                count += 1
                if count >= limit:
                    break
                if rate:
                    time.sleep(1/rate)
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)
    print(f'Sent {count} transactions; dataset_id={dataset_id}; topic={topic()}', flush=True)
    return count


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('csv')
    p.add_argument('--limit', type=int, default=500)
    p.add_argument('--rate', type=float, default=100)
    p.add_argument('--dataset-id')
    p.add_argument('--namespace', help='Isolate account histories for benchmark runs')
    a = p.parse_args()
    replay(a.csv, a.limit, a.rate, a.dataset_id, a.namespace)
