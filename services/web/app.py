"""FDS-Lite web screen: shows the pipeline state and sends real PaySim rows.

Reads Kafka offsets, MySQL and Redis (read-only) plus the PaySim CSV (with its
ground-truth labels). It writes only to Kafka (the same messages the replayer
sends). It never changes the worker, the API or the database.
"""

import json
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

import pymysql
import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from pydantic import BaseModel

from services.web import logic
from services.web.paysim import PaySim, PaySimError

LOG = logging.getLogger("fds.web")
STATIC = Path(__file__).parent / "static"

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "fds.transactions")
GROUP = os.getenv("KAFKA_GROUP_ID", "fds-detector-test379-v1")
RUN_ID = os.getenv("FDS_RUN_ID", "test379-v1")
MYSQL = dict(
    host=os.getenv("MYSQL_HOST", "mysql"),
    port=int(os.getenv("MYSQL_PORT", "3306")),
    user=os.getenv("MYSQL_USER", "fds"),
    password=os.getenv("MYSQL_PASSWORD", ""),
    database=os.getenv("MYSQL_DATABASE", "fds_lite"),
    connect_timeout=5,
    cursorclass=pymysql.cursors.DictCursor,
)

app = FastAPI(title="FDS-Lite web screen", docs_url=None, redoc_url=None)
paysim = PaySim(os.getenv("PAYSIM_PATH", "/app/data/raw/paysim.csv"))

_lock = threading.Lock()
_samples = deque(maxlen=120)  # (ts, kafka_in, kafka_done)
_state = {"stats": None, "error": None, "high": None}
_sent = {}      # tx_id -> {"tx":..., "answer": bool}, so a trace works before the DB has the row
_hw = [0]       # highest real PaySim row this process has sent
_retry = [None]  # after_row to resume from when a run lost rows (failed rows are sent again)
_producer = None
_producer_lock = threading.Lock()
_redis = None


# ---------------------------------------------------------------- Kafka / MySQL helpers

def _consumer():
    return KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=GROUP, enable_auto_commit=False)


def _offsets(consumer):
    parts = consumer.partitions_for_topic(TOPIC) or set()
    tps = [TopicPartition(TOPIC, p) for p in sorted(parts)]
    end = consumer.end_offsets(tps)
    total_in = sum(end.values())
    done = 0
    for tp in tps:
        committed = consumer.committed(tp)
        done += int(getattr(committed, "offset", committed) or 0)
    return total_in, done


def _query(sql, args=()):
    conn = pymysql.connect(**MYSQL)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()
    finally:
        conn.close()


def _db_high_row():
    rows = _query(
        "SELECT MAX(CAST(SUBSTRING_INDEX(tx_id, ':', -1) AS UNSIGNED)) AS m FROM TransactionData "
        "WHERE tx_id LIKE 'paysim-v1:%%' AND CHAR_LENGTH(tx_id) <= 17"
    )
    return int(rows[0]["m"] or 0)


def _kafka_high_row():
    """Highest real PaySim row among the newest messages (also covers rows the DB never stores)."""
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False)
    best = 0
    try:
        parts = consumer.partitions_for_topic(TOPIC) or set()
        tps = [TopicPartition(TOPIC, p) for p in sorted(parts)]
        if not tps:
            return 0
        consumer.assign(tps)
        end = consumer.end_offsets(tps)
        begin = consumer.beginning_offsets(tps)
        for tp in tps:
            consumer.seek(tp, max(begin[tp], end[tp] - 60))
        for _ in range(6):
            batch = consumer.poll(timeout_ms=800, max_records=400)
            for records in batch.values():
                for record in records:
                    try:
                        row = logic.real_row_number(json.loads(record.value)["tx_id"])
                    except (ValueError, KeyError, TypeError):
                        continue
                    best = max(best, row or 0)
            if all(consumer.position(tp) >= end[tp] for tp in tps):
                break
    finally:
        consumer.close(autocommit=False)
    return best


def _refresh_high():
    high = max(_db_high_row(), _kafka_high_row())
    with _lock:
        _state["high"] = high
    return high


def _after_row():
    """Rows up to this number were already sent; the next data starts right after it."""
    if _retry[0] is not None:
        return _retry[0]
    with _lock:
        high = _state["high"]
    if high is None:
        high = _refresh_high()
    return max(high, _hw[0])


# ---------------------------------------------------------------- background sampling

def _sample_loop():
    consumer = None
    tick = 0
    while True:
        try:
            if consumer is None:
                consumer = _consumer()
            total_in, done = _offsets(consumer)
            det = _query("SELECT COUNT(*) AS n, COALESCE(SUM(is_suspicious),0) AS bad FROM DetectionData")[0]
            txn = _query("SELECT COUNT(*) AS n FROM TransactionData")[0]
            now = time.time()
            with _lock:
                _samples.append((now, total_in, done))
                in_rate, done_rate = logic.rates(list(_samples))
                _state["stats"] = {
                    "kafka_in": total_in, "kafka_done": done, "lag": max(total_in - done, 0),
                    "detected": int(det["n"]), "suspicious": int(det["bad"]),
                    "stored": int(txn["n"]),
                    "in_rate": round(in_rate, 1), "done_rate": round(done_rate, 1),
                }
                _state["error"] = None
            if tick % 5 == 0 and not _load["running"]:
                _refresh_high()
        except Exception as exc:  # noqa: BLE001 - keep sampling; show the failure on screen
            LOG.warning("sampling failed: %s", type(exc).__name__)
            _state["error"] = type(exc).__name__
            if consumer is not None:
                try:
                    consumer.close(autocommit=False)
                except Exception:  # noqa: BLE001
                    pass
                consumer = None
        tick += 1
        time.sleep(1)


def _history():
    """Per-second in/done rates over the sampled window, oldest first."""
    with _lock:
        data = list(_samples)
    points = []
    for prev, cur in zip(data, data[1:]):
        span = cur[0] - prev[0]
        if span > 0:
            points.append({"in": max(cur[1] - prev[1], 0) / span, "done": max(cur[2] - prev[2], 0) / span})
    return points[-60:]


@app.on_event("startup")
def _startup():
    logging.basicConfig(level=logging.INFO)
    threading.Thread(target=_sample_loop, daemon=True).start()


# ---------------------------------------------------------------- pages and stats

@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/stats")
def stats():
    with _lock:
        data = _state["stats"]
        error = _state["error"]
    if data is None:
        return {"ready": False, "error": error}
    data = dict(data)
    data["history"] = _history()
    data["ready"] = True
    data["server_time"] = time.time()
    data["error"] = error
    return data


@app.get("/api/suspicious")
def suspicious(limit: int = 8, since: float = 0.0):
    limit = max(1, min(limit, 50))
    since_utc = datetime.utcfromtimestamp(max(since, 0.0))
    rows = _query(
        "SELECT d.tx_id, d.risk_score, d.processed_at, t.type, t.amount, t.nameOrig "
        "FROM DetectionData d JOIN TransactionData t ON t.tx_id = d.tx_id "
        "WHERE d.is_suspicious = 1 AND d.processed_at >= %s ORDER BY d.processed_at DESC LIMIT %s",
        (since_utc, limit),
    )
    return [
        {"tx_id": r["tx_id"], "score": r["risk_score"], "type": r["type"], "amount": r["amount"],
         "nameOrig": r["nameOrig"], "time": (r["processed_at"] + timedelta(hours=9)).strftime("%H:%M:%S")}  # DB stores UTC; show KST
        for r in rows
    ]


# ---------------------------------------------------------------- the dataset (with answers)

def _data_error(exc):
    return {"ok": False, "error": str(exc)}


@app.get("/api/dataset")
def dataset(count: int = 1000):
    """Preview of the next `count` PaySim rows to be sent, with their ground-truth answers."""
    count = max(1, min(count, logic.MAX_LOAD_COUNT))
    try:
        after = _after_row()
        start_after = _window_after(after, count)
        data = paysim.preview(start_after, count)
    except PaySimError as exc:
        return _data_error(exc)
    data.update(ok=True, after_row=after, skipped=start_after - after,
                window_found=paysim.fraud_window_after(after, count, _min_fraud(count)) is not None)
    return data


def _min_fraud(count):
    """A load run starts where the next `count` rows hold at least this many fraud rows (>= 0.2%)."""
    return max(5, count // 500)


def _window_after(after, count):
    """Where a load run of `count` rows resumes: a fraud-bearing window, else right after `after`."""
    found = paysim.fraud_window_after(after, count, _min_fraud(count))
    return after if found is None else found


def _pick(kind):
    if kind not in ("suspicious", "normal"):
        raise HTTPException(status_code=400, detail="unknown scenario")
    try:
        found = paysim.next_model_row(_after_row(), fraud=(kind == "suspicious"))
    except PaySimError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from None
    if found is None:
        raise HTTPException(status_code=404, detail="더 보낼 PaySim 거래가 없습니다.")
    return found


@app.get("/api/next")
def next_row(kind: str):
    row, tx, fraud = _pick(kind)
    return {"row": row, "tx": tx, "answer": fraud}


class Inject(BaseModel):
    kind: str


def _get_producer():
    global _producer
    with _producer_lock:
        if _producer is None:
            _producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP, acks="all", linger_ms=20,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
        return _producer


@app.post("/api/inject")
def inject(body: Inject):
    row, tx, fraud = _pick(body.kind)
    try:
        _get_producer().send(TOPIC, key=tx["nameDest"], value=tx).get(timeout=10)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="Kafka send failed: " + type(exc).__name__) from None
    _hw[0] = max(_hw[0], row)
    _sent[tx["tx_id"]] = {"tx": tx, "answer": fraud}
    if len(_sent) > 200:
        _sent.pop(next(iter(_sent)))
    return {"tx_id": tx["tx_id"], "tx": tx, "answer": fraud, "sent_at": time.time()}


# ---------------------------------------------------------------- load run (real PaySim rows)

_load = {"running": False, "sent": 0, "total": 0, "rate": 0, "error": None, "started_at": None,
         "first_row": None, "last_row": None, "fraud": 0, "failed": 0}
_load_stop = threading.Event()
_load_guard = threading.Lock()


_ack_lock = threading.Lock()


def _acked(row, fraud):
    """Broker confirmed this row: only now does it count as sent."""
    with _ack_lock:
        _load["sent"] += 1
        _load["fraud"] += 1 if fraud else 0
        _load["first_row"] = row if _load["first_row"] is None else min(_load["first_row"], row)
        _load["last_row"] = row if _load["last_row"] is None else max(_load["last_row"], row)
        _hw[0] = max(_hw[0], row)


def _failed(row, exc):
    """Broker did not confirm: count it, stop the run, and resume from the earliest failed row.

    Rows already confirmed after it are safe to send again (the worker returns the saved
    result for a tx_id it has done); a row that was never confirmed must not be skipped.
    """
    LOG.warning("kafka send failed: %s", type(exc).__name__)
    with _ack_lock:
        _load["failed"] += 1
        _retry[0] = row - 1 if _retry[0] is None else min(_retry[0], row - 1)
        _load["error"] = ("Kafka 전송 실패(%s) %d건. 다음 실행은 실패한 거래부터 다시 보냅니다."
                          % (type(exc).__name__, _load["failed"]))
    _load_stop.set()


def _run_load(rate, count, after):
    try:
        producer = _get_producer()
        started = time.monotonic()
        issued = 0
        for row, tx, fraud in paysim.rows(after, count):
            if _load_stop.is_set():
                break
            # Pace by rows handed to Kafka; `sent` only counts broker-confirmed rows.
            wait = issued / rate - (time.monotonic() - started)
            if wait > 0:
                time.sleep(wait)
            future = producer.send(TOPIC, key=tx["nameDest"], value=tx)
            future.add_callback(lambda _meta, r=row, f=fraud: _acked(r, f))
            future.add_errback(lambda exc, r=row: _failed(r, exc))
            issued += 1
        producer.flush(timeout=15)  # waits until every callback has run
    except PaySimError as exc:
        _load["error"] = str(exc)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("load failed: %s", type(exc).__name__)
        with _ack_lock:  # unconfirmed rows may exist: resend this whole window next time (idempotent)
            if _retry[0] is None:
                _retry[0] = after
        _load["error"] = "Kafka 전송 실패: " + type(exc).__name__ + ". 다음 실행은 같은 구간부터 다시 보냅니다."
    finally:
        _load["running"] = False


class LoadRequest(BaseModel):
    rate: int
    count: int


@app.post("/api/load/start")
def load_start(body: LoadRequest):
    try:
        rate, count = logic.clamp_load(body.rate, body.count)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    with _load_guard:
        if _load["running"]:
            raise HTTPException(status_code=409, detail="이미 전송 중입니다.")
        try:
            if _retry[0] is not None:
                after = _retry[0]  # resume exactly where unconfirmed rows start; no window skipping
            else:
                after = _window_after(_after_row(), count)
            if paysim.preview(after, 1)["total"] == 0:
                raise HTTPException(status_code=404, detail="더 보낼 PaySim 거래가 없습니다.")
        except PaySimError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None
        _load_stop.clear()
        _retry[0] = None  # consumed; a new failure sets it again
        _load.update(running=True, sent=0, total=count, rate=rate, error=None, started_at=time.time(),
                     first_row=None, last_row=None, fraud=0, failed=0)
    threading.Thread(target=_run_load, args=(rate, count, after), daemon=True).start()
    return dict(_load)


@app.post("/api/load/stop")
def load_stop():
    _load_stop.set()
    return dict(_load)


@app.get("/api/load")
def load_status():
    return dict(_load)


@app.get("/api/result")
def result(first: int, last: int):
    """Detection vs ground truth for the transactions the worker scored in [first, last]."""
    rows = _query(
        "SELECT COALESCE(SUM(g.isFraud = 1 AND d.is_suspicious = 1), 0) AS tp, "
        "COALESCE(SUM(g.isFraud = 0 AND d.is_suspicious = 1), 0) AS fp, "
        "COALESCE(SUM(g.isFraud = 1 AND d.is_suspicious = 0), 0) AS fn, "
        "COALESCE(SUM(g.isFraud = 0 AND d.is_suspicious = 0), 0) AS tn "
        "FROM DetectionData d JOIN GroundTruthData g ON g.tx_id = d.tx_id "
        "WHERE CHAR_LENGTH(d.tx_id) <= 17 "
        "AND CAST(SUBSTRING_INDEX(d.tx_id, ':', -1) AS UNSIGNED) BETWEEN %s AND %s",
        (first, last),
    )[0]
    return {k: int(v) for k, v in rows.items()}


# ---------------------------------------------------------------- trace of one transaction

def _redis_client():
    global _redis
    if _redis is None:
        _redis = redis.Redis(
            host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")),
            password=os.getenv("REDIS_PASSWORD") or None, socket_timeout=3, decode_responses=True,
        )
    return _redis


@app.get("/api/trace/{tx_id}")
def trace(tx_id: str):
    sent = _sent.get(tx_id)
    tx = sent["tx"] if sent else None
    rows = _query("SELECT * FROM DetectionData WHERE tx_id = %s", (tx_id,))
    det = rows[0] if rows else None
    rows = _query("SELECT * FROM TransactionData WHERE tx_id = %s", (tx_id,))
    tx_row = rows[0] if rows else None
    if tx is None and tx_row is not None:
        tx = {k: tx_row[k] for k in ("type", "amount", "nameOrig", "nameDest")}
    cached = None
    try:
        raw = _redis_client().get(logic.done_key(RUN_ID, tx_id))
        cached = json.loads(raw)["result"] if raw else None
    except Exception as exc:  # noqa: BLE001
        LOG.warning("redis read failed: %s", type(exc).__name__)
    return {"tx_id": tx_id, "answer": sent["answer"] if sent else None,
            "stages": logic.trace_stages(tx, cached, det, tx_row)}
