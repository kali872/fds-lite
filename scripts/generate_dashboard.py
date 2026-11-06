"""Generate the checked-in Grafana dashboard without third-party dependencies."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = {'type': 'mysql', 'uid': 'fds-mysql'}
panels = []


def panel(title, kind, sql, x, y, w, h):
    panels.append(dict(id=len(panels)+1, title=title, type=kind, datasource=DS,
        gridPos=dict(x=x, y=y, w=w, h=h),
        targets=[dict(refId='A', datasource=DS, rawQuery=True, rawSql=sql, format='table')],
        options=dict(reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
        fieldConfig=dict(defaults=dict(decimals=0), overrides=[])))


for i, (title, expr) in enumerate([
    ('처리 거래 수', 'COUNT(*)'), ('모델 경고 REVIEW', 'COALESCE(SUM(final_flag),0)'),
    ('통과 PASS', 'COALESCE(SUM(NOT final_flag),0)'), ('송신 계좌 수', 'COUNT(DISTINCT sender_account_id)')]):
    panel(title, 'stat', f'SELECT {expr} AS value FROM fds_results', i*6, 0, 6, 4)
panel('워커 처리 시간 - commit 전 (ms)', 'stat',
      'SELECT COALESCE(AVG(processing_ms),0) AS value FROM fds_results', 0, 4, 6, 4)
panels[-1]['fieldConfig']['defaults']['decimals'] = 2
panel('가상 데모 모델로 처리한 거래', 'stat',
      'SELECT COALESCE(SUM(synthetic_model),0) AS value FROM fds_results', 6, 4, 6, 4)
panel('거부·격리한 메시지', 'stat', 'SELECT COUNT(*) AS value FROM fds_rejections', 12, 4, 6, 4)
panel('대기 알림 - 기본 전송 OFF', 'stat',
      'SELECT COUNT(*) AS value FROM fds_alert_outbox WHERE delivered_at IS NULL', 18, 4, 6, 4)
panel('최근 거래 - REVIEW는 확인 필요 / 사기 확정이 아님', 'table',
    "SELECT processed_at,transaction_id,step,transaction_type,amount,history_count,risk_score,threshold,"
    "CASE WHEN final_flag THEN 'REVIEW' ELSE 'PASS' END AS decision,"
    "model_version,synthetic_model FROM fds_results ORDER BY processed_at DESC LIMIT 100", 0, 8, 24, 12)
panels[-1]['fieldConfig']['overrides'] = [
    dict(matcher=dict(id='byName', options=name), properties=[dict(id='decimals', value=4)])
    for name in ['risk_score', 'threshold']]
dashboard = dict(uid='fds-overview', title='FDS-Lite 거래 탐지 현황', schemaVersion=39,
    version=1, refresh='5s', time={'from': 'now-6h', 'to': 'now'}, tags=['fds-lite'], panels=panels)
out = ROOT/'infra/grafana/dashboards/fds-overview.json'
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(dashboard, indent=2)+'\n')
print(out)
