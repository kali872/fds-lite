import json
from contextlib import contextmanager
from datetime import timezone
from pathlib import Path

import pymysql

from .config import ROOT, db_options


@contextmanager
def connection():
    conn = pymysql.connect(**db_options(), cursorclass=pymysql.cursors.DictCursor)
    try:
        yield conn
    finally:
        conn.close()


def initialize():
    sql = (ROOT/'infra/database/schema.sql').read_text()
    with connection() as conn, conn.cursor() as cur:
        for statement in sql.split(';'):
            if statement.strip():
                cur.execute(statement)
        # Preserve any data from the short-lived development prototype without
        # requiring its removed fields on new model-only inserts.
        cur.execute('SHOW COLUMNS FROM fds_results')
        existing = {row['Field']: row['Null'] for row in cur.fetchall()}
        for column, declaration in {
            'rule_flag': 'BOOLEAN NULL', 'rule_hits': 'JSON NULL',
            'rule_version': 'VARCHAR(100) NULL',
        }.items():
            if existing.get(column) == 'NO':
                cur.execute(f'ALTER TABLE fds_results MODIFY COLUMN {column} {declaration}')
        conn.commit()
    print('Application tables ready', flush=True)


def stats():
    with connection() as conn, conn.cursor() as cur:
        cur.execute('SELECT COUNT(*) AS total, COALESCE(SUM(final_flag),0) AS suspicious, '
                    'COALESCE(SUM(model_flag),0) AS model_flagged '
                    'FROM fds_results')
        result = cur.fetchone()
        cur.execute('SELECT COUNT(*) AS n FROM fds_rejections')
        result['rejected'] = cur.fetchone()['n']
        cur.execute('SELECT COUNT(*) AS n FROM fds_alert_outbox WHERE delivered_at IS NULL')
        result['pending_alerts'] = cur.fetchone()['n']
    return {key: int(value) for key, value in result.items()}


def recent_results(limit=20):
    if not 1 <= limit <= 1000:
        raise ValueError('limit must be between 1 and 1000')
    with connection() as conn, conn.cursor() as cur:
        cur.execute('SELECT * FROM fds_results ORDER BY processed_at DESC LIMIT %s', (limit,))
        rows = cur.fetchall()
    return [dict(schema_version='1.0', transaction_id=row['transaction_id'],
        risk_score=float(row['risk_score']), threshold=float(row['threshold']),
        decision='REVIEW' if row['final_flag'] else 'PASS', model_version=row['model_version'],
        feature_version=row['feature_version'], synthetic_model=bool(row['synthetic_model']),
        processed_at=row['processed_at'].replace(tzinfo=timezone.utc).isoformat()) for row in rows]


def dump_json(obj):
    return json.dumps(obj, separators=(',', ':'), sort_keys=True)


def load_json(obj):
    return json.loads(obj) if isinstance(obj, str) else obj


def model_path():
    import os
    return Path(os.getenv('MODEL_DIR', '/models/current'))
