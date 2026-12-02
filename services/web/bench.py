"""Throughput / latency benchmark for the detection pipeline.

Sends real PaySim rows to Kafka at several target rates and measures, for each rate:
  * throughput  - confirmed rows / seconds from the first send until the worker group
                  has committed every one of them
  * peak lag    - most rows waiting in Kafka at any sample (0.5 s interval)
  * drain time  - seconds the worker kept working after the last row was sent
  * judge time  - time until the model's decision: DetectionData.processed_at (the worker
                  stamps it right after the model decides, before it calls the API) minus
                  the send time. It is NOT the time the row was saved in MySQL, and only
                  rows the model scores (TRANSFER / CASH_OUT) have it.

How the limit ("saturated throughput") is computed: a run is saturated when its peak lag is
above --saturation-lag (default 100 rows waiting). The limit is the mean `throughput` of
those runs; the script prints which target rates were used. If no run saturates the limit
was not reached, so raise --rates.

Comparing worker counts: a row that was already processed is answered from Redis, so the
same rows cannot be measured twice. Use --scored-share (e.g. 0.4) so every run sends the
same number of model-scored rows; `mix` shows the share actually sent.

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


SCORED_TYPES = {"TRANSFER", "CASH_OUT"}  # the only types the model scores


def pick_rows(after, count, share):
    """The next `count` rows after `after`.

    With `share`, exactly round(count * share) of them are model-scored types and the rest
    are others, so runs are comparable; rows that do not fit the mix are skipped (not sent).
    """
    if share is None:
        return list(web.paysim.rows(after, count))
    need_scored = round(count * share)
    need_other = count - need_scored
    picked, scored, other = [], 0, 0
    for item in web.paysim.rows(after):
        if item[1]["type"] in SCORED_TYPES:
            if scored < need_scored:
                picked.append(item)
                scored += 1
        elif other < need_other:
            picked.append(item)
            other += 1
        if scored >= need_scored and other >= need_other:
            return picked
    raise SystemExit("not enough PaySim rows left after row %d for this mix" % after)


def run_once(rate, count, after, drain_timeout, share=None):
    total0, done0 = wait_idle(timeout=180)
    rows = pick_rows(after, count, share)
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
        "mix": round(sum(1 for _r, tx, _f in rows if tx["type"] in SCORED_TYPES) / count, 3),
    }

    first, last = rows[0][0], rows[-1][0]
    decided = web._query(
        "SELECT CAST(SUBSTRING_INDEX(tx_id, ':', -1) AS UNSIGNED) AS r, processed_at FROM DetectionData "
        "WHERE tx_id LIKE 'paysim-v1:%%' AND CHAR_LENGTH(tx_id) <= 17 "
        "AND CAST(SUBSTRING_INDEX(tx_id, ':', -1) AS UNSIGNED) BETWEEN %s AND %s", (first, last))
    judge_times = [epoch_utc(r["processed_at"]) - sent_at[r["r"]] for r in decided if r["r"] in sent_at]
    result["scored"] = len(judge_times)
    if judge_times:
        result["judge_p50_ms"] = round(percentile(judge_times, 50) * 1000)
        result["judge_p95_ms"] = round(percentile(judge_times, 95) * 1000)
        result["judge_max_ms"] = round(max(judge_times) * 1000)
        result["negative"] = sum(1 for v in judge_times if v < 0)
    return result, last


COLUMNS = ["workers", "rate_target", "rows", "send_rate", "finished", "throughput", "drain_s",
           "peak_lag", "mix", "scored", "judge_p50_ms", "judge_p95_ms", "judge_max_ms", "negative"]


def saturated_limit(results, lag_threshold):
    """Mean throughput of the runs whose peak lag exceeded the threshold, and which runs those were."""
    hot = [r for r in results if r.get("finished") and r["peak_lag"] > lag_threshold]
    if not hot:
        return None
    return round(sum(r["throughput"] for r in hot) / len(hot), 1), [r["rate_target"] for r in hot]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rates", default="20,50,100", help="target rows per second, comma separated")
    ap.add_argument("--count", type=int, default=500, help="rows per run")
    ap.add_argument("--workers", type=int, default=1, help="worker count, written to the result only")
    ap.add_argument("--drain-timeout", type=int, default=240, help="seconds to wait for the worker after sending")
    ap.add_argument("--csv", action="store_true", help="print CSV instead of a table")
    ap.add_argument("--saturation-lag", type=int, default=100,
                    help="a run counts as saturated when this many rows were ever waiting (default 100)")
    ap.add_argument("--scored-share", type=float, default=None,
                    help="share of model-scored rows (TRANSFER/CASH_OUT) in every run, e.g. 0.4")
    args = ap.parse_args()

    rates = [int(v) for v in args.rates.split(",") if v.strip()]
    if not rates or any(r < 1 for r in rates) or args.count < 1:
        raise SystemExit("rates and count must be positive")
    if args.scored_share is not None and not 0 < args.scored_share <= 1:
        raise SystemExit("--scored-share must be in (0, 1]")

    after = max(web._db_high_row(), web._kafka_high_row())
    out = []
    for rate in rates:
        print("run: %d rows at %d/s starting after row %d" % (args.count, rate, after), file=sys.stderr)
        result, after = run_once(rate, args.count, after, args.drain_timeout, args.scored_share)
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

    limit = saturated_limit(out, args.saturation_lag)
    if limit:
        print("limit: %s rows/s = mean throughput of the runs with peak_lag > %d (target rates %s)"
              % (limit[0], args.saturation_lag, ", ".join(str(r) for r in limit[1])), file=sys.stderr)
    else:
        print("limit: not reached (no run had peak_lag > %d); raise --rates" % args.saturation_lag, file=sys.stderr)


if __name__ == "__main__":
    main()
