"""Real-service acceptance checks using only uniquely named test resources."""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient

from .broker import ensure_topic
from .config import bootstrap
from .contracts import InvalidTransaction
from .engine import Engine
from .model import Detector
from .notify import once
from .storage import connection, initialize, load_json, model_path


def sql(statement, params=()):
    with connection() as conn, conn.cursor() as cur:
        cur.execute(statement, params)
        value = cur.fetchall()
        conn.commit()
        return value


def wait_for(predicate, timeout=60):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.2)
    raise AssertionError('Timed out waiting for real-service acceptance condition')


def main():
    initialize()
    suffix = uuid.uuid4().hex[:16]
    prefix, account = f'it-{suffix}', f'it-account-{suffix}'
    test_topic = f'fds.integration.{suffix}'
    os.environ['KAFKA_TOPIC'] = test_topic
    os.environ['KAFKA_GROUP_ID'] = f'fds-it-{suffix}'
    ensure_topic()
    engine = Engine(Detector(model_path()))
    processes = []
    producer = None
    server = None
    log = tempfile.TemporaryFile(mode='w+')

    def tx(number, step=1, amount='100.00', sender=account):
        return dict(schema_version='1.0', transaction_id=f'{prefix}:{number}', step=step,
            sender_account_id=sender, receiver_account_id='it-receiver',
            transaction_type='TRANSFER', amount=amount, sender_balance_before='500000.00')

    def start_worker():
        process = subprocess.Popen([sys.executable, '-m', 'fds.worker'], stdout=log, stderr=log,
                                   env={**os.environ, 'PYTHONUNBUFFERED': '1'})
        processes.append(process)
        return process

    def stop_worker(process):
        process.terminate()
        try:
            process.wait(timeout=25)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        assert process.returncode in (0, -15), 'Worker exited with an error; inspect acceptance log'

    def count():
        return sql('SELECT COUNT(*) AS n FROM fds_results WHERE transaction_id LIKE %s', (prefix+':%',))[0]['n']

    try:
        # Fail after the DB commit, before cache acknowledgement, then replay.
        obj = tx('cache-recovery', sender=account+'-recovery')
        original_eval = engine.redis.eval

        def fail(*_args, **_kwargs):
            raise ConnectionError('intentional test failure')

        engine.redis.eval = fail
        try:
            engine.process(obj)
        except ConnectionError:
            pass
        else:
            raise AssertionError('Injected cache failure did not occur')
        engine.redis.eval = original_eval
        _, duplicate = engine.process(obj)
        assert duplicate
        state = sql('SELECT state_version FROM fds_account_state WHERE account_id=%s',
                    (account+'-recovery',))[0]
        assert state['state_version'] == 1
        engine.redis.delete('fds:account:'+account+'-recovery')
        engine.process(obj)
        assert engine.redis.hget('fds:account:'+account+'-recovery', 'version') == '1'
        print('PASS DB-before-Redis crash replay; cache-loss recovery; history counted once', flush=True)
        engine.redis.hset('fds:account:'+account+'-recovery', 'history', '{broken-json')
        recovered, _ = engine.process(tx('corrupt-cache', sender=account+'-recovery'))
        assert recovered['history_count'] == 1
        assert engine.redis.hget('fds:account:'+account+'-recovery', 'version') == '2'
        print('PASS corrupt cache ignored and repaired without rejecting valid transaction', flush=True)

        try:
            engine.process({**obj, 'amount': '999.00'})
        except InvalidTransaction:
            pass
        else:
            raise AssertionError('Conflicting transaction ID was accepted')
        print('PASS conflicting duplicate payload rejected', flush=True)

        # A computation failure before commit must not leave an incremented account.
        rollback_obj = tx('rollback', sender=account+'-rollback')
        original_score = engine.detector.score
        engine.detector.score = fail
        try:
            engine.process(rollback_obj)
        except ConnectionError:
            pass
        engine.detector.score = original_score
        assert not sql('SELECT * FROM fds_results WHERE transaction_id=%s', (rollback_obj['transaction_id'],))
        assert not sql('SELECT * FROM fds_account_state WHERE account_id=%s', (account+'-rollback',))
        print('PASS pre-commit failure rolls back result and account state', flush=True)

        # Actual producer -> broker -> separate worker process -> DB -> Redis.
        baseline = count()
        producer = KafkaProducer(bootstrap_servers=bootstrap(), acks='all')
        worker = start_worker()
        for obj in [tx(1), tx(2), tx(3, step=2, amount='250000.00'), tx(1)]:
            producer.send(test_topic, key=account.encode(), value=json.dumps(obj).encode()).get(timeout=30)
        invalid = producer.send(test_topic, key=b'bad-key', value=b'{invalid-json').get(timeout=30)
        producer.flush()
        wait_for(lambda: count() == baseline+3)
        reject_key = f'{test_topic}:{invalid.partition}:{invalid.offset}'
        wait_for(lambda: bool(sql('SELECT * FROM fds_rejections WHERE message_key=%s', (reject_key,))))
        stop_worker(worker)
        state = sql('SELECT * FROM fds_account_state WHERE account_id=%s', (account,))[0]
        assert state['state_version'] == 3 and len(load_json(state['history'])) == 3
        large = sql('SELECT * FROM fds_results WHERE transaction_id=%s', (f'{prefix}:3',))[0]
        assert large['final_flag'] == large['model_flag']
        print('PASS Kafka -> worker -> model-only result -> MySQL/Redis; invalid message quarantine', flush=True)

        restarted = start_worker()
        producer.send(test_topic, key=account.encode(), value=json.dumps(tx(1)).encode()).get(timeout=30)
        marker = producer.send(test_topic, key=account.encode(), value=json.dumps(tx(4, step=2)).encode()).get(timeout=30)
        wait_for(lambda: count() == baseline+4)
        stop_worker(restarted)
        assert sql('SELECT state_version FROM fds_account_state WHERE account_id=%s', (account,))[0]['state_version'] == 4
        assert engine.redis.hget('fds:account:'+account, 'version') == '4'
        from kafka import TopicPartition
        inspector = KafkaConsumer(bootstrap_servers=bootstrap(), group_id=os.environ['KAFKA_GROUP_ID'],
                                  enable_auto_commit=False)
        committed = inspector.committed(TopicPartition(test_topic, marker.partition))
        inspector.close(autocommit=False)
        assert committed >= marker.offset+1
        print('PASS worker restart + duplicate replay + durable offset commit; no double history', flush=True)

        received = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                received.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *_):
                pass

        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f'http://127.0.0.1:{server.server_port}/test'
        # Force the test model's score only for this isolated alert test, so it
        # remains independent of how a real PaySim model scores the sample.
        engine.detector.score = lambda _: 1.0
        alert_obj = tx('alert', sender=account+'-alert')
        engine.process(alert_obj)
        engine.detector.score = original_score
        assert once(url, alert_obj['transaction_id'])
        assert not once(url, alert_obj['transaction_id'])
        assert len(received) == 1 and received[0]['allowed_mentions'] == {'parse': []}
        assert sql('SELECT delivered_at FROM fds_alert_outbox WHERE transaction_id=%s',
                   (alert_obj['transaction_id'],))[0]['delivered_at']
        print('PASS alert outbox -> local mock webhook; delivered alert not resent', flush=True)
        print('All real-service acceptance checks passed. No external Discord message sent.', flush=True)
    finally:
        if server:
            server.shutdown()
            server.server_close()
        for process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        if producer:
            producer.close(timeout=10)
        # Only resources owned by this invocation are removed.
        for table in ['fds_alert_outbox', 'fds_results']:
            sql(f'DELETE FROM {table} WHERE transaction_id LIKE %s', (prefix+':%',))
        sql('DELETE FROM fds_account_state WHERE account_id LIKE %s', (account+'%',))
        sql('DELETE FROM fds_rejections WHERE message_key LIKE %s', (test_topic+':%',))
        for name in ['', '-recovery', '-rollback', '-alert']:
            engine.redis.delete('fds:account:'+account+name)
        admin = KafkaAdminClient(bootstrap_servers=bootstrap())
        admin.delete_topics([test_topic])
        admin.close()
        log.seek(0)
        if sys.exc_info()[0] is not None:
            print('Worker diagnostics (credentials are not logged):\n'+log.read()[-4000:], file=sys.stderr)
        log.close()


if __name__ == '__main__':
    main()
