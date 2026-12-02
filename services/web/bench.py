"""Throughput / latency benchmark for the detection pipeline.

Sends real PaySim rows to Kafka at several target rates and measures, for each rate:
  * throughput  - confirmed rows / seconds from the first send until the worker group
                  has committed every one of them
  * peak lag    - most rows waiting in Kafka at any sample (0.5 s interval)
  * drain time  - seconds the worker kept working after the last row was sent
  * latency     - stored time (DetectionData.processed_at) minus the send time,
                  only for rows the model scored (TRANSFER / CASH_OUT)

Run it inside the web container (it has the PaySim file and the Kafka/MySQL settings):

    docker compose exec -T web python -m services.web.bench --rates 20,50,100 --count 500

The rows it sends are stored like any other run, so each run moves the "next data"
position forward. It only writes to Kafka, like the web screen and the replayer.
"""

import argparse
import calendar
import csv
import json
import sys
import threading
import time

from kafka import KafkaProducer

from services.web import app as web

SAMPLE_EVERY = 0.5


def percentile(values, pct):
    """Nearest-rank percentile of a non-empty list."""
    ordered = sorted(values)
    rank = max(1, -(-len(ordered) * pct // 100))  # ceil without math
    return ordered[int(rank) - 1]


def epoch_utc(moment):
    return calendar.timegm(moment.timetuple()) + moment.microsecond / 1e6


class Sampler(threading.Thread):
    """Records (time, rows in Kafka, rows committed by the worker group) while a run is going."""

    def __init__(self):
        super().__init__(daemon=True)
        self.samples = []
        self._halt = threading.Event()

    def run(self):
        consumer = web._consumer()
        try:
            while not self._halt.is_set():
                total_in, done = web._offsets(consumer)
                self.samples.append((time.time(), total_in, done))
                self._halt.wait(SAMPLE_EVERY)
        finally:
            consumer.close(autocommit=False)

    def stop(self):
        self._halt.set()
        self.join(timeout=5)


def wait_idle(timeout):
    """The worker must have caught up before a run, or the run would measure old backlog."""
    consumer = web._consumer()
    try:
        deadline = time.time() + timeout
        while time.time() < deadline:
            total_in, done = web._offsets(consumer)
            if total_in - done <= 0:
                return total_in, done
            time.sleep(1)
    finally:
        consumer.close(autocommit=False)
    raise SystemExit("worker lag did not reach 0 within %ds; fix that before measuring" % timeout)


def run_once(rate, count, after, drain_timeout):
    total0, done0 = wait_idle(timeout=180)
    rows = list(web.paysim.rows(after, count))
    if len(rows) < count:
        raise SystemExit("only %d PaySim rows left after row %d" % (len(rows), after))

    producer = KafkaProducer(
        bootstrap_servers=web.BOOTSTRAP, acks="all", linger_ms=20,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    acked, failed, sent_at = [0], [0], {}
    sampler = Sampler()
    sampler.start()
    started = time.time()
    last_issue = started
    try:
        for i, (row, tx, _fraud) in enumerate(rows):
            wait = i / rate - (time.time() - started)
            if wait > 0:
                time.sleep(wait)
            last_issue = sent_at[row] = time.time()
            future = producer.send(web.TOPIC, key=tx["nameDest"], value=tx)
            future.add_callback(lambda _meta: acked.__setitem__(0, acked[0] + 1))
            future.add_errback(lambda _exc: failed.__setitem__(0, failed[0] + 1))
        producer.flush(timeout=30)
        if failed[0] or acked[0] != count:
            raise SystemExit("Kafka confirmed %d of %d rows (%d failed)" % (acked[0], count, failed[0]))

        finished = None
        deadline = last_issue + drain_timeout
        while time.time() < deadline and finished is None:
            for ts, _total_in, done in list(sampler.samples):
                if done - done0 >= count:
                    finished = ts
                    break
            time.sleep(0.2)
    finally:
        sampler.stop()
        producer.close()

    peak_lag = max((total_in - done for _ts, total_in, done in sampler.samples), default=0)
    result = {
        "rate_target": rate,
        "rows": count,
        "send_rate": round(count / max(last_issue - started, 1e-9), 1),
        "finished": finished is not None,
        "throughput": round(count / (finished - started), 1) if finished else None,
        "drain_s": round(max(finished - last_issue, 0), 1) if finished else None,
        "peak_lag": peak_lag,
    }

    first, last = rows[0][0], rows[-1][0]
    stored = web._query(
        "SELECT CAST(SUBSTRING_INDEX(tx_id, ':', -1) AS UNSIGNED) AS r, processed_at FROM DetectionData "
        "WHERE tx_id LIKE 'paysim-v1:%%' AND CHAR_LENGTH(tx_id) <= 17 "
        "AND CAST(SUBSTRING_INDEX(tx_id, ':', -1) AS UNSIGNED) BETWEEN %s AND %s", (first, last))
    latencies = [epoch_utc(r["processed_at"]) - sent_at[r["r"]] for r in stored if r["r"] in sent_at]
    result["scored"] = len(latencies)
    if latencies:
        result["lat_p50_ms"] = round(percentile(latencies, 50) * 1000)
        result["lat_p95_ms"] = round(percentile(latencies, 95) * 1000)
        result["lat_max_ms"] = round(max(latencies) * 1000)
        result["negative"] = sum(1 for v in latencies if v < 0)
    return result, last


COLUMNS = ["workers", "rate_target", "rows", "send_rate", "finished", "throughput", "drain_s",
           "peak_lag", "scored", "lat_p50_ms", "lat_p95_ms", "lat_max_ms", "negative"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rates", default="20,50,100", help="target rows per second, comma separated")
    ap.add_argument("--count", type=int, default=500, help="rows per run")
    ap.add_argument("--workers", type=int, default=1, help="worker count, written to the result only")
    ap.add_argument("--drain-timeout", type=int, default=240, help="seconds to wait for the worker after sending")
    ap.add_argument("--csv", action="store_true", help="print CSV instead of a table")
    args = ap.parse_args()

    rates = [int(v) for v in args.rates.split(",") if v.strip()]
    if not rates or any(r < 1 for r in rates) or args.count < 1:
        raise SystemExit("rates and count must be positive")

    after = max(web._db_high_row(), web._kafka_high_row())
    out = []
    for rate in rates:
        print("run: %d rows at %d/s starting after row %d" % (args.count, rate, after), file=sys.stderr)
        result, after = run_once(rate, args.count, after, args.drain_timeout)
        result["workers"] = args.workers
        out.append(result)
        print("  -> " + ", ".join("%s=%s" % (k, result.get(k)) for k in COLUMNS if k in result), file=sys.stderr)

    if args.csv:
        writer = csv.DictWriter(sys.stdout, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(out)
    else:
        print("  ".join("%12s" % c for c in COLUMNS))
        for row in out:
            print("  ".join("%12s" % row.get(c, "") for c in COLUMNS))


if __name__ == "__main__":
    main()
