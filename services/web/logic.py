"""Pure helpers for the FDS-Lite web screen (no third-party imports, easy to test)."""

import hashlib
import time

# Injected transactions use a reserved tx_id range far above PaySim's ~6.4M rows,
# so they can never collide with a later replay of the real data.
INJECT_BASE = 9_000_000_000_000
FIRST_TEST_STEP = 379

SCENARIOS = {
    # kind: (type, amount, oldbalanceOrg)
    "suspicious": ("TRANSFER", 2_500_000.0, 2_500_000.0),
    "normal": ("TRANSFER", 1_500.0, 400_000.0),
}


def build_injection(kind, step, now_ms=None):
    """Return (tx dict, kafka key). Each call targets a brand-new destination account."""
    if kind not in SCENARIOS:
        raise ValueError("unknown scenario")
    tx_type, amount, balance = SCENARIOS[kind]
    row = INJECT_BASE + int(time.time() * 1000 if now_ms is None else now_ms)
    tx = {
        "schema_version": "1.0",
        "tx_id": "paysim-v1:%d" % row,
        "step": max(int(step), FIRST_TEST_STEP),
        "nameOrig": "CWEB%d" % row,
        "nameDest": "MWEB%d" % row,
        "type": tx_type,
        "amount": amount,
        "oldbalanceOrg": balance,
    }
    return tx, tx["nameDest"]


def done_key(run_id, tx_id):
    """Redis key where the worker caches a processed transaction's result."""
    return "fds:state:%s:done:%s" % (run_id, hashlib.sha256(tx_id.encode()).hexdigest())


def rates(samples, window=3):
    """Per-second rates from the last `window` seconds of (ts, in, done) samples."""
    if len(samples) < 2:
        return 0.0, 0.0
    newest = samples[-1]
    base = samples[0]
    for item in samples:
        if newest[0] - item[0] <= window:
            base = item
            break
    span = newest[0] - base[0]
    if span <= 0:
        return 0.0, 0.0
    return (
        max(newest[1] - base[1], 0) / span,
        max(newest[2] - base[2], 0) / span,
    )


def explain(tx, features):
    """Plain-language reasons derived from the model's input features (a hint, not the model's own logic)."""
    reasons = []
    if features.get("dest_prev_count") == 0:
        reasons.append("받는 계좌가 처음 거래하는 계좌입니다. (이전 거래 0건)")
    ratio = features.get("amount_ratio")
    if isinstance(ratio, (int, float)) and ratio >= 0.9:
        reasons.append("송금액이 보내는 사람 잔액의 대부분입니다.")
    if tx.get("type") in ("TRANSFER", "CASH_OUT"):
        reasons.append("거래 유형이 %s입니다. 이 유형에서 사기가 발생합니다." % tx["type"])
    return reasons


def trace_stages(tx, cached, stored_detection, stored_tx):
    """Build the five trace steps for one transaction from what each system knows."""
    stages = []
    stages.append({"key": "kafka", "title": "거래가 도착했습니다", "done": tx is not None,
                   "text": "%s %s원 · %s → %s" % (tx["type"], format(int(tx["amount"]), ","),
                                                  tx["nameOrig"], tx["nameDest"]) if tx else ""})
    features = (cached or {}).get("features")
    stages.append({"key": "redis", "title": "받는 계좌의 이력을 찾아봤습니다", "done": features is not None,
                   "text": ("이전 거래 %s건" % features["dest_prev_count"]) if features else ""})
    prediction = (cached or {}).get("prediction")
    model_done = prediction is not None or (cached is not None and cached.get("status") == "not_evaluated")
    if prediction:
        verdict = "이상 거래" if prediction["is_suspicious"] else "정상"
        text = "위험 점수 %.4f (기준 %.4f 이상이면 이상 거래) → %s" % (
            prediction["risk_score"], prediction["threshold"], verdict)
    elif model_done:
        text = "이 거래 유형은 모델 판정 대상이 아닙니다."
    else:
        text = ""
    stages.append({"key": "model", "title": "위험 점수를 계산했습니다", "done": model_done, "text": text,
                   "score": prediction["risk_score"] if prediction else None,
                   "threshold": prediction["threshold"] if prediction else None,
                   "suspicious": prediction["is_suspicious"] if prediction else None,
                   "reasons": explain(tx, features) if (tx and features and prediction and prediction["is_suspicious"]) else []})
    stored = stored_detection is not None and stored_tx is not None
    stages.append({"key": "db", "title": "결과를 저장했습니다", "done": stored,
                   "text": "판정과 거래 내용이 DB에 저장됐습니다." if stored else ""})
    alert = stored and bool(stored_detection["is_suspicious"])
    stages.append({"key": "alert", "title": "Discord 알림을 요청했습니다", "done": alert,
                   "text": "이상 거래라서 알림 서비스에 전송을 요청했습니다." if alert else
                           ("정상 거래라서 알림이 없습니다." if stored else "")})
    return stages
