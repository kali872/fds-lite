import argparse
import json
import logging
import os
import time
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .storage import connection, load_json
from .health import beat

LOG = logging.getLogger('fds.notify')


def webhook_url():
    value = os.getenv('DISCORD_WEBHOOK_URL', '')
    if not value:
        return None
    u = urlparse(value)
    discord = u.scheme == 'https' and u.hostname in {'discord.com', 'canary.discord.com', 'ptb.discord.com'}
    local_test = os.getenv('ALLOW_LOCAL_WEBHOOK_TEST') == '1' and u.scheme == 'http' and u.hostname == '127.0.0.1'
    if not (local_test or (discord and u.path.startswith('/api/webhooks/'))) or u.username or u.password:
        raise ValueError('Webhook must be an HTTPS Discord webhook or explicitly enabled local test')
    return value


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def once(url, transaction_id=None):
    # A lease supports multiple notifier processes. External delivery is at-least-once:
    # a crash after Discord accepts but before DB acknowledgement may duplicate an alert.
    with connection() as conn, conn.cursor() as cur:
        sql = ('SELECT * FROM fds_alert_outbox WHERE delivered_at IS NULL '
               'AND available_at<=UTC_TIMESTAMP() ')
        params = ()
        if transaction_id:
            sql += 'AND transaction_id=%s '
            params = (transaction_id,)
        cur.execute(sql + 'ORDER BY available_at LIMIT 1 FOR UPDATE SKIP LOCKED', params)
        row = cur.fetchone()
        if not row:
            return False
        cur.execute('UPDATE fds_alert_outbox SET available_at=DATE_ADD(UTC_TIMESTAMP(),INTERVAL 60 SECOND),'
                    'attempts=attempts+1 WHERE transaction_id=%s', (row['transaction_id'],))
        conn.commit()
    data = load_json(row['payload'])
    prefix = '[SYNTHETIC DEMO] ' if data['synthetic_model'] else '[FDS] '
    text = prefix + f"REVIEW {data['transaction_id']} score={data['risk_score']:.4f}"
    request = Request(url, data=json.dumps({'content': text, 'allowed_mentions': {'parse': []}}).encode(),
                      headers={'Content-Type': 'application/json', 'User-Agent': 'FDS-Lite/1.0'}, method='POST')
    try:
        with build_opener(NoRedirect()).open(request, timeout=10) as response:
            if response.status not in (200, 204):
                raise RuntimeError('Unexpected webhook response')
    except HTTPError as exc:
        delay = 30
        if exc.code == 429:
            try:
                delay = min(3600, max(1, int(float(json.loads(exc.read()).get('retry_after', 30)))+1))
            except (ValueError, TypeError):
                pass
        with connection() as conn, conn.cursor() as cur:
            cur.execute('UPDATE fds_alert_outbox SET available_at=DATE_ADD(UTC_TIMESTAMP(),INTERVAL %s SECOND) '
                        'WHERE transaction_id=%s', (delay, row['transaction_id']))
            conn.commit()
        LOG.warning('Webhook HTTP %s; retry retained', exc.code)
        return True
    with connection() as conn, conn.cursor() as cur:
        cur.execute('UPDATE fds_alert_outbox SET delivered_at=UTC_TIMESTAMP() WHERE transaction_id=%s',
                    (row['transaction_id'],))
        conn.commit()
    LOG.info('Alert delivered transaction=%s', row['transaction_id'])
    return True


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--once', action='store_true')
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    url = webhook_url()
    if not url:
        print('Discord disabled: outbox retained; no messages sent', flush=True)
        if args.once:
            return
        while True:
            beat('notifier')
            time.sleep(30)
    while True:
        beat('notifier')
        try:
            found = once(url)
        except Exception as exc:
            LOG.warning('Webhook unavailable (%s); retry retained', type(exc).__name__)
            found = False
        if args.once:
            return
        if not found:
            time.sleep(3)


if __name__ == '__main__':
    main()
