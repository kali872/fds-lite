"""FDS-Lite web screen: shows the pipeline state and injects demo transactions.

Reads Kafka offsets, MySQL and Redis (read-only) and writes only to Kafka
(demo transactions). It never changes the worker, the API or the database.
"""

import json
import logging
import os
import threading
import time
from collections import deque
from datetime import timedelta
from pathlib import Path

import pymysql
import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from pydantic import BaseModel

from services.web import logic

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

_lock = threading.Lock()
_samples = deque(maxlen=120)  # (ts, kafka_in, kafka_done)
_state = {"stats": None, "error": None}
_injected = {}  # tx_id -> tx, kept so a trace works before the DB has the row
_producer = None
_redis = None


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


def _sample_loop():
    consumer = None
    while True:
        try:
            if consumer is None:
                consumer = _consumer()
            total_in, done = _offsets(consumer)
            det = _query("SELECT COUNT(*) AS n, COALESCE(SUM(is_suspicious),0) AS bad FROM DetectionData")[0]
            txn = _query("SELECT COUNT(*) AS n, COALESCE(MAX(step),0) AS step FROM TransactionData")[0]
            now = time.time()
            with _lock:
                _samples.append((now, total_in, done))
                in_rate, done_rate = logic.rates(list(_samples))
                _state["stats"] = {
                    "kafka_in": total_in, "kafka_done": done, "lag": max(total_in - done, 0),
                    "detected": int(det["n"]), "suspicious": int(det["bad"]),
                    "stored": int(txn["n"]), "max_step": int(txn["step"]),
                    "in_rate": round(in_rate, 1), "done_rate": round(done_rate, 1),
                }
                _state["error"] = None
        except Exception as exc:  # noqa: BLE001 - keep sampling; show the failure on screen
            LOG.warning("sampling failed: %s", type(exc).__name__)
            _state["error"] = type(exc).__name__
            if consumer is not None:
                try:
                    consumer.close(autocommit=False)
                except Exception:  # noqa: BLE001
                    pass
                consumer = None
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
    data.pop("history", None)
    data["history"] = _history()
    data["ready"] = True
    data["error"] = error
    return data


@app.get("/api/suspicious")
def suspicious(limit: int = 8):
    limit = max(1, min(limit, 50))
    rows = _query(
        "SELECT d.tx_id, d.risk_score, d.processed_at, t.type, t.amount, t.nameOrig "
        "FROM DetectionData d JOIN TransactionData t ON t.tx_id = d.tx_id "
        "WHERE d.is_suspicious = 1 ORDER BY d.processed_at DESC LIMIT %s",
        (limit,),
    )
    return [
        {"tx_id": r["tx_id"], "score": r["risk_score"], "type": r["type"], "amount": r["amount"],
         "nameOrig": r["nameOrig"], "time": (r["processed_at"] + timedelta(hours=9)).strftime("%H:%M:%S")}  # DB stores UTC; show KST
        for r in rows
    ]


class Inject(BaseModel):
    kind: str


@app.post("/api/inject")
def inject(body: Inject):
    global _producer
    with _lock:
        step = (_state["stats"] or {}).get("max_step", 0)
    try:
        tx, key = logic.build_injection(body.kind, step)
    except ValueError:
        raise HTTPException(status_code=400, detail="unknown scenario") from None
    try:
        if _producer is None:
            _producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP, acks="all",
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
        _producer.send(TOPIC, key=key, value=tx).get(timeout=10)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="Kafka send failed: " + type(exc).__name__) from None
    _injected[tx["tx_id"]] = tx
    if len(_injected) > 200:
        _injected.pop(next(iter(_injected)))
    return {"tx_id": tx["tx_id"], "tx": tx, "sent_at": time.time()}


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
    tx = _injected.get(tx_id)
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
    return {"tx_id": tx_id, "stages": logic.trace_stages(tx, cached, det, tx_row)}
