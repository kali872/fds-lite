"""Pure helpers for the FDS-Lite web screen (no third-party imports, easy to test)."""

import hashlib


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
    """Short reasons derived from the model's input features (a hint, not the model's own logic)."""
    reasons = []
    if features.get("dest_prev_count") == 0:
        reasons.append("처음 거래하는 받는 계좌 (이전 거래 0건)")
    ratio = features.get("amount_ratio")
    if isinstance(ratio, (int, float)) and ratio >= 0.9:
        reasons.append("잔액 대부분을 송금")
    if tx.get("type") in ("TRANSFER", "CASH_OUT"):
        reasons.append("거래 유형 %s (사기 발생 유형)" % tx["type"])
    return reasons


def trace_stages(tx, cached, stored_detection, stored_tx):
    """Build the five trace steps for one transaction from what each system knows."""
    stages = []
    stages.append({"key": "kafka", "title": "거래 도착", "done": tx is not None,
                   "text": "%s %s원 · %s → %s" % (tx["type"], format(int(tx["amount"]), ","),
                                                  tx["nameOrig"], tx["nameDest"]) if tx else ""})
    features = (cached or {}).get("features")
    stages.append({"key": "redis", "title": "받는 계좌 이력 조회", "done": features is not None,
                   "text": ("이전 거래 %s건" % features["dest_prev_count"]) if features else ""})
    prediction = (cached or {}).get("prediction")
    model_done = prediction is not None or (cached is not None and cached.get("status") == "not_evaluated")
    if prediction:
        verdict = "이상 거래" if prediction["is_suspicious"] else "정상"
        text = "점수 %.4f · 기준 %.4f 이상 → %s" % (
            prediction["risk_score"], prediction["threshold"], verdict)
    elif model_done:
        text = "판정 대상 아님 (이체·현금 인출만 판정)"
    else:
        text = ""
    stages.append({"key": "model", "title": "위험 점수 계산", "done": model_done, "text": text,
                   "score": prediction["risk_score"] if prediction else None,
                   "threshold": prediction["threshold"] if prediction else None,
                   "suspicious": prediction["is_suspicious"] if prediction else None,
                   "reasons": explain(tx, features) if (tx and features and prediction and prediction["is_suspicious"]) else []})
    stored = stored_detection is not None and stored_tx is not None
    stages.append({"key": "db", "title": "결과 저장", "done": stored,
                   "text": "판정·거래 내용 DB 저장 완료" if stored else ""})
    alert = stored and bool(stored_detection["is_suspicious"])
    stages.append({"key": "alert", "title": "Discord 알림", "done": alert,
                   "text": "이상 거래 · 알림 요청 완료" if alert else
                           ("정상 거래 · 알림 없음" if stored else "")})
    return stages


MAX_LOAD_COUNT = 20_000
MAX_LOAD_RATE = 5_000


def clamp_load(rate, count):
    """Validate the load request; raises ValueError with a user-facing reason."""
    if not isinstance(rate, int) or not 1 <= rate <= MAX_LOAD_RATE:
        raise ValueError("속도는 1~%d건/초여야 합니다." % MAX_LOAD_RATE)
    if not isinstance(count, int) or not 1 <= count <= MAX_LOAD_COUNT:
        raise ValueError("총 건수는 1~%d건이어야 합니다." % MAX_LOAD_COUNT)
    return rate, count


MAX_PAYSIM_ROW = 10_000_000  # PaySim has ~6.36M rows; bigger numbers are demo-only ids from older runs


def real_row_number(tx_id):
    """Row number of a real PaySim tx_id, or None for anything else."""
    prefix = "paysim-v1:"
    if not tx_id.startswith(prefix) or not tx_id[len(prefix):].isdigit():
        return None
    row = int(tx_id[len(prefix):])
    return row if row <= MAX_PAYSIM_ROW else None
