"""Run from repository root: python -m services.detector.worker.

Demo path: Kafka -> Redis/model -> Java HTTP API -> explicit offset commit.
Non-model transaction types update Redis only. No DB recovery API is required.
"""

import argparse
import hashlib
import json
import logging
import math
import os
import signal
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from dotenv import dotenv_values

from services.state.destination_history import (
    FEATURE_COLUMNS,
    DestinationHistory,
    encode,
)
from services.state.redis_client import ENV_FILE, create_redis_client

ROOT = Path(__file__).resolve().parents[2]
LOG = logging.getLogger("fds.worker")
# ALREADY_STORED: the API found identical rows from a previous delivery (e.g. a
# crash after the API commit but before the Kafka offset commit). Different content
# is still HTTP 409 and stops the worker.
STORED_STATUSES = {"STORED", "ALREADY_STORED"}


class WorkerError(RuntimeError):
    """Safe-to-log failure; the current Kafka offset must not be committed."""


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: tuple
    topic: str
    group_id: str
    run_id: str
    model_path: Path
    api_url: str
    api_timeout: float

    @classmethod
    def load(cls, env_file=ENV_FILE, environ=None):
        config = dict(dotenv_values(env_file, interpolate=False))
        config.update(os.environ if environ is None else environ)
        run_id = config.get("FDS_RUN_ID", "test379-v1")
        servers = tuple(
            value.strip()
            for value in config.get(
                "KAFKA_BOOTSTRAP_SERVERS",
                "127.0.0.1:" + config.get("KAFKA_HOST_PORT", "19092"),
            ).split(",")
            if value.strip()
        )
        topic = config.get("KAFKA_TOPIC", "fds.transactions")
        group = config.get("KAFKA_GROUP_ID", "fds-detector-" + run_id)
        if not servers or not topic.strip() or not group.strip():
            raise ValueError("Kafka address, topic and group must not be empty")
        model_path = Path(config.get("FDS_MODEL_PATH", "ml/models/fraud_model.joblib"))
        if not model_path.is_absolute():
            model_path = ROOT / model_path
        api_url = config.get("FDS_API_URL", "http://127.0.0.1:18080/api/data")
        parsed = urlsplit(api_url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(
                "FDS_API_URL must be an HTTP(S) URL without credentials/query/fragment"
            )
        timeout = float(config.get("FDS_API_TIMEOUT", "10"))
        if not math.isfinite(timeout) or not 0 < timeout <= 60:
            raise ValueError("FDS_API_TIMEOUT must be between 0 and 60 seconds")
        return cls(servers, topic, group, run_id, model_path, api_url, timeout)


class HttpSink:
    def __init__(self, url, timeout=10):
        self.url, self.timeout = url, timeout

    def save(self, payload):
        request = Request(
            self.url,
            data=encode(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                if response.status not in (200, 201):
                    raise WorkerError(
                        "API did not confirm storage; offset was not committed"
                    )
                body = response.read(1024 * 1024 + 1)
        except HTTPError as exc:
            if exc.code == 409:
                raise WorkerError(
                    "API HTTP 409: existing tx_id requires verification; offset was not committed"
                ) from None
            raise WorkerError(
                f"API HTTP {exc.code}: check Java API schema/server; offset was not committed"
            ) from None
        except (URLError, TimeoutError, OSError):
            raise WorkerError(
                "API connection failed; offset was not committed"
            ) from None
        if len(body) > 1024 * 1024:
            raise WorkerError("API response exceeds size limit")
        try:
            receipt = json.loads(body)
        except (ValueError, UnicodeDecodeError):
            raise WorkerError(
                "API returned invalid JSON; storage was not confirmed"
            ) from None
        if (
            not isinstance(receipt, dict)
            or receipt.get("status") not in STORED_STATUSES
            or receipt.get("tx_id") != payload["detection"]["tx_id"]
        ):
            raise WorkerError("API storage receipt did not match the transaction")
        if receipt["status"] == "ALREADY_STORED":
            LOG.info(
                "tx_id=%s already stored with identical content; treating as stored",
                receipt["tx_id"],
            )


def _reject_constant(value):
    raise ValueError("NaN/Infinity are not valid transaction JSON numbers")


class DetectorWorker:
    def __init__(self, state, predictor, sink, model_version):
        self.state, self.predictor, self.sink = state, predictor, sink
        self.model_version = model_version
        self.threshold = float(predictor.threshold)
        if not math.isfinite(self.threshold) or not 0 <= self.threshold <= 1:
            raise ValueError("Model threshold must be finite and within [0,1]")

    def _predict(self, features):
        predicted = self.predictor.predict(features)
        score = float(predicted["risk_score"])
        if not math.isfinite(score) or not 0 <= score <= 1:
            raise WorkerError("Model returned an invalid risk score")
        if predicted["is_suspicious"] != (score >= self.threshold):
            raise WorkerError("Model label disagrees with its saved threshold")
        # Cache the model identity/time WITH the prediction in Redis so an HTTP
        # failure followed by redelivery cannot relabel it using another model.
        return {
            "risk_score": score,
            "threshold": self.threshold,
            "is_suspicious": score >= self.threshold,
            "model_version": self.model_version,
            "processed_at": datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
        }

    def handle(self, value, key):
        if not isinstance(value, (bytes, str)):
            raise TypeError("Kafka value must contain UTF-8 JSON")
        tx = json.loads(value, parse_constant=_reject_constant)
        if not isinstance(tx, dict):
            raise TypeError("Transaction must be a JSON object")
        key = key.decode("utf-8") if isinstance(key, bytes) else key
        if key is None or key != tx.get("nameDest"):
            raise ValueError("Kafka key must equal transaction.nameDest")
        result = self.state.process(tx, self._predict)
        if result["status"] == "not_evaluated":
            # No fabricated score/normal label. Java currently requires a
            # detection, so non-model transactions are not posted to its API.
            return result
        prediction = result["prediction"]
        required = {
            "risk_score",
            "threshold",
            "is_suspicious",
            "model_version",
            "processed_at",
        }
        if not required.issubset(prediction):
            raise WorkerError(
                "Cached result has no model metadata; use a fresh demo run"
            )
        transaction = {
            name: tx[name]
            for name in (
                "schema_version",
                "tx_id",
                "step",
                "nameOrig",
                "nameDest",
                "type",
                "amount",
                "oldbalanceOrg",
            )
        }
        payload = {
            "transaction": transaction,
            "detection": dict(prediction, tx_id=tx["tx_id"]),
        }
        self.sink.save(payload)
        return result


class OffsetBatcher:
    """Remember the next offset of every SUCCESSFUL record and commit them together.

    Only offsets of records that were fully handled (API stored) are ever added, so a
    commit can never move past an unfinished record. Committing every record costs one
    Kafka round trip (about 7 ms here); batching removes that wait. If the worker stops
    before a flush, the last few records are delivered again; Redis (`done` key) and the
    API (`ALREADY_STORED`) make that harmless.
    """

    def __init__(self, commit, max_records=1, max_seconds=0.2, clock=time.monotonic):
        if max_records < 1 or max_seconds <= 0:
            raise ValueError("Commit batch size and interval must be positive")
        self._commit, self.max_records, self.max_seconds = commit, max_records, max_seconds
        self._clock = clock
        self.pending = {}
        self._count = 0
        self._first = None

    def add(self, topic, partition, next_offset):
        key = (topic, partition)
        self.pending[key] = max(next_offset, self.pending.get(key, 0))
        self._count += 1
        if self._first is None:
            self._first = self._clock()
        if self._count >= self.max_records or self._clock() - self._first >= self.max_seconds:
            self.flush()

    def flush(self):
        if not self.pending:
            return
        self._commit(dict(self.pending))  # if this raises, nothing is forgotten
        self.pending.clear()
        self._count = 0
        self._first = None


def consume(consumer, worker, commit=None, max_messages=None, batcher=None):
    """Handle records in order; commit only offsets of records that succeeded.

    Without a batcher every record is committed on its own (`commit(topic, partition,
    next_offset)`). With one, commits are grouped, and whatever already succeeded is
    committed before an error or a stop leaves this function.
    """
    if batcher is None:
        batcher = OffsetBatcher(
            lambda offsets: [commit(t, p, o) for (t, p), o in offsets.items()]
        )
    count = 0
    try:
        for record in consumer:
            result = worker.handle(record.value, record.key)
            batcher.add(record.topic, record.partition, record.offset + 1)
            LOG.info(
                "tx_id=%s status=%s dest_prev_count=%s risk_score=%s partition=%s offset=%s",
                result["tx_id"],
                result["status"],
                result["features"]["dest_prev_count"],
                (result["prediction"] or {}).get("risk_score"),
                record.partition,
                record.offset,
            )
            count += 1
            if max_messages is not None and count >= max_messages:
                break
    finally:
        batcher.flush()
    return count


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ENV_FILE)
    parser.add_argument("--max-messages", type=int)
    args = parser.parse_args(argv)
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages must be positive")
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    # Avoid third-party logs that may expose full connection settings.
    logging.getLogger("kafka").setLevel(logging.WARNING)
    redis_client = consumer = None
    try:
        from kafka import ConsumerRebalanceListener, KafkaConsumer, TopicPartition
        from kafka.structs import OffsetAndMetadata

        from ml.predict import FraudPredictor

        settings = Settings.load(args.env_file)
        predictor = FraudPredictor(settings.model_path)
        if list(predictor.model.feature_name_) != list(FEATURE_COLUMNS):
            raise WorkerError(
                "Saved model does not match the agreed five input features"
            )
        digest = hashlib.sha256(settings.model_path.read_bytes()).hexdigest()[:12]
        redis_client = create_redis_client(args.env_file)
        redis_client.ping()
        state = DestinationHistory(redis_client, settings.run_id)
        state.metadata()  # Refuse to run before the initial snapshot is ready.
        worker = DetectorWorker(
            state,
            predictor,
            HttpSink(settings.api_url, settings.api_timeout),
            "lightgbm-" + digest,
        )
        consumer = KafkaConsumer(
            bootstrap_servers=list(settings.bootstrap_servers),
            group_id=settings.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=1,
            max_poll_interval_ms=300000,
            allow_auto_create_topics=False,
            consumer_timeout_ms=500,  # lets an idle worker flush pending commits
        )
        if settings.topic not in consumer.topics():
            raise WorkerError(
                "Kafka topic does not exist; create the configured topic first"
            )
        batcher = OffsetBatcher(
            lambda offsets: consumer.commit(
                {
                    TopicPartition(t, p): OffsetAndMetadata(o, "")
                    for (t, p), o in offsets.items()
                }
            ),
            max_records=int(os.environ.get("FDS_COMMIT_BATCH", "50")),
            max_seconds=float(os.environ.get("FDS_COMMIT_INTERVAL", "0.2")),
        )

        class FlushBeforeRebalance(ConsumerRebalanceListener):
            def on_partitions_revoked(self, revoked):
                batcher.flush()  # commit finished work before another worker takes over

            def on_partitions_assigned(self, assigned):
                pass

        consumer.subscribe([settings.topic], listener=FlushBeforeRebalance())
        LOG.info(
            "Worker ready: topic=%s run_id=%s model=%s threshold=%.12g",
            settings.topic,
            settings.run_id,
            worker.model_version,
            worker.threshold,
        )

        # docker stop sends SIGTERM: stop through the normal path so pending commits flush.
        def stop(_signum, _frame):
            raise KeyboardInterrupt

        signal.signal(signal.SIGTERM, stop)
        done = 0
        while args.max_messages is None or done < args.max_messages:
            left = None if args.max_messages is None else args.max_messages - done
            done += consume(consumer, worker, max_messages=left, batcher=batcher)
        return 0
    except KeyboardInterrupt:
        LOG.info("Worker stopped; unfinished record remains uncommitted")
        return 0
    except Exception as exc:  # noqa: BLE001 - CLI boundary sanitizes third-party errors.
        # Never print transaction bodies, .env values or HTTP response bodies.
        detail = (
            str(exc)
            if isinstance(exc, (WorkerError, ValueError, FileNotFoundError))
            else type(exc).__name__
        )
        LOG.error("Worker stopped without committing the failed record: %s", detail)
        return 1
    finally:
        if consumer is not None:
            consumer.close(autocommit=False)
        if redis_client is not None:
            redis_client.close()


if __name__ == "__main__":
    raise SystemExit(main())
