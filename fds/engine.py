import hashlib
import time

import redis

from .config import redis_options
from .contracts import InvalidTransaction, Transaction
from .features import FEATURE_VERSION, feature_values, next_history
from .storage import connection, dump_json, load_json

# Cache updates are monotonic. Durable MySQL state is authoritative for recovery.
# Redis loss/stale snapshots never change model features on replay.
CACHE_LUA = """
local version = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
if tonumber(ARGV[1]) >= version then
  redis.call('HSET', KEYS[1], 'version', ARGV[1], 'history', ARGV[2])
  redis.call('EXPIRE', KEYS[1], ARGV[3])
end
return 1
"""


class Engine:
    def __init__(self, detector):
        self.detector = detector
        self.redis = redis.Redis(**redis_options())

    def process(self, obj):
        tx = Transaction.parse(obj)
        start = time.monotonic()
        with connection() as conn, conn.cursor() as cur:
            try:
                cur.execute('INSERT IGNORE INTO fds_account_state(account_id,history) VALUES(%s,%s)',
                            (tx.sender_account_id, '[]'))
                cur.execute('SELECT * FROM fds_account_state WHERE account_id=%s FOR UPDATE',
                            (tx.sender_account_id,))
                state = cur.fetchone()
                cur.execute('SELECT * FROM fds_results WHERE transaction_id=%s', (tx.transaction_id,))
                existing = cur.fetchone()
                if existing:
                    if existing['payload_hash'] != tx.digest():
                        raise InvalidTransaction('transaction_id_payload_conflict')
                    result, duplicate = existing, True
                else:
                    if tx.step < state['max_step']:
                        raise InvalidTransaction('late_transaction_step')
                    history = load_json(state['history'])
                    # Use Redis only if its version matches the locked durable state.
                    cached = self.redis.hgetall(f'fds:account:{tx.sender_account_id}')
                    if cached.get('version') == str(state['state_version']):
                        try:
                            cached_history = load_json(cached['history'])
                        except (KeyError, ValueError, TypeError):
                            cached_history = None
                        if cached_history == history:
                            history = cached_history
                    values = feature_values(tx, history)
                    score = self.detector.score(values)
                    model_flag = score >= self.detector.threshold
                    result = dict(transaction_id=tx.transaction_id, payload_hash=tx.digest(),
                        payload=dump_json(tx.json()), sender_account_id=tx.sender_account_id,
                        step=tx.step, transaction_type=tx.transaction_type, amount=tx.amount,
                        history_count=values[2], history_sum=str(values[3]), risk_score=score,
                        threshold=self.detector.threshold, model_flag=model_flag,
                        final_flag=model_flag, model_version=self.detector.metadata['model_version'],
                        feature_version=FEATURE_VERSION,
                        synthetic_model=self.detector.metadata['synthetic_demo_only'],
                        account_version=state['state_version']+1,
                        processing_ms=(time.monotonic()-start)*1000)
                    columns = ','.join(result)
                    cur.execute(f'INSERT INTO fds_results ({columns}) VALUES ({",".join(["%s"]*len(result))})',
                                list(result.values()))
                    state.update(state_version=result['account_version'], max_step=tx.step,
                                 history=next_history(tx, history))
                    cur.execute('UPDATE fds_account_state SET state_version=%s,max_step=%s,history=%s '
                                'WHERE account_id=%s',
                        (state['state_version'], state['max_step'], dump_json(state['history']), tx.sender_account_id))
                    if result['final_flag']:
                        cur.execute('INSERT INTO fds_alert_outbox(transaction_id,payload) VALUES(%s,%s)',
                            (tx.transaction_id, dump_json(dict(transaction_id=tx.transaction_id,
                             risk_score=score, synthetic_model=result['synthetic_model']))))
                    duplicate = False
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        # Commit Kafka only after this succeeds. On failure replay finds the durable result,
        # restores the latest cache and never increments history a second time.
        self.redis.eval(CACHE_LUA, 1, f'fds:account:{tx.sender_account_id}', state['state_version'],
                        state['history'] if isinstance(state['history'], str) else dump_json(state['history']),
                        86400)
        return result, duplicate


def reject(topic, partition, offset, raw, reason):
    with connection() as conn, conn.cursor() as cur:
        cur.execute('INSERT IGNORE INTO fds_rejections(message_key,reason,payload_hash) VALUES(%s,%s,%s)',
                    (f'{topic}:{partition}:{offset}', reason[:100], hashlib.sha256(raw or b'').hexdigest()))
        conn.commit()
