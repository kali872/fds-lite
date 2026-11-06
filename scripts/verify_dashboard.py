"""Verify provisioned dashboard and real SQL through Grafana; no secrets printed."""
import base64
import json
import os
from pathlib import Path
import sys
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fds import config


def request(path, body=None):
    url = 'http://127.0.0.1:'+os.getenv('GRAFANA_HOST_PORT', '13000')+path
    credentials = base64.b64encode((os.getenv('GRAFANA_ADMIN_USER', 'admin')+':'+
                                    os.environ['GRAFANA_ADMIN_PASSWORD']).encode()).decode()
    req = Request(url, data=None if body is None else json.dumps(body).encode(),
                  headers={'Authorization': 'Basic '+credentials, 'Content-Type': 'application/json'})
    with urlopen(req, timeout=20) as r:
        return json.load(r)


if __name__ == '__main__':
    assert config.ROOT.is_dir()
    dashboard = request('/api/dashboards/uid/fds-overview')
    assert len(dashboard['dashboard']['panels']) >= 8
    result = request('/api/ds/query', {'queries': [{'refId': 'A',
        'datasource': {'type': 'mysql', 'uid': 'fds-mysql'},
        'rawSql': 'SELECT COUNT(*) AS total FROM fds_results', 'format': 'table'}],
        'from': '0', 'to': '9999999999999'})
    frame = result['results']['A']['frames'][0]
    count = frame['data']['values'][0][0]
    print(f'PASS provisioned dashboard and Grafana -> MySQL SQL; total transactions={count}')
