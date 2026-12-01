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


# ---- load mode: synthetic traffic -------------------------------------------------
# Demo traffic for throughput tests. It is NOT PaySim data: ids live in their own
# range (INJECT_BASE + ms*1000 + n) so they never collide with PaySim rows or with
# the single injected transactions above.

LOAD_TYPES = (("PAYMENT", 0.35), ("CASH_OUT", 0.30), ("TRANSFER", 0.25), ("CASH_IN", 0.08), ("DEBIT", 0.02))
MAX_LOAD_COUNT = 20_000
MAX_LOAD_RATE = 5_000


class LoadGenerator:
    def __init__(self, step, run_ms, rng):
        self.step = max(int(step), FIRST_TEST_STEP)
        self.run_ms = int(run_ms)
        self.rng = rng
        self.n = 0
        self.dests = []

    def _type(self):
        pick, total = self.rng.random(), 0.0
        for name, weight in LOAD_TYPES:
            total += weight
            if pick <= total:
                return name
        return LOAD_TYPES[0][0]

    def _dest(self):
        if self.dests and self.rng.random() < 0.7:
            return self.rng.choice(self.dests)
        name = "MLOAD%d-%d" % (self.run_ms, len(self.dests))
        if len(self.dests) < 300:
            self.dests.append(name)
        return name

    def next(self):
        """Return (tx, kafka key). Row numbers only increase, so per-destination order holds."""
        self.n += 1
        tx_type = self._type()
        median = 3_000.0 if tx_type in ("PAYMENT", "DEBIT") else 80_000.0
        amount = round(median * self.rng.lognormvariate(0, 1.0), 2)
        # Most senders hold well above the amount; a few empty their account.
        balance = amount if self.rng.random() < 0.03 else round(amount * self.rng.uniform(1.2, 20), 2)
        row = INJECT_BASE + self.run_ms * 1000 + self.n
        dest = self._dest()
        tx = {
            "schema_version": "1.0",
            "tx_id": "paysim-v1:%d" % row,
            "step": self.step,
            "nameOrig": "CLOAD%d-%d" % (self.run_ms, self.n),
            "nameDest": dest,
            "type": tx_type,
            "amount": max(amount, 0.01),
            "oldbalanceOrg": max(balance, 0.01),
        }
        return tx, dest


def clamp_load(rate, count):
    """Validate the load request; raises ValueError with a user-facing reason."""
    if not isinstance(rate, int) or not 1 <= rate <= MAX_LOAD_RATE:
        raise ValueError("속도는 1~%d건/초여야 합니다." % MAX_LOAD_RATE)
    if not isinstance(count, int) or not 1 <= count <= MAX_LOAD_COUNT:
        raise ValueError("총 건수는 1~%d건이어야 합니다." % MAX_LOAD_COUNT)
    return rate, count
