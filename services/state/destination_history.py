"""Destination counts for the agreed PaySim v1 stream (standalone Redis).

The predictor callback must have no external side effects: WATCH retries may
call it again. MySQL delivery and Kafka offset commits belong to the caller.
"""

import hashlib
import json
import math
import re

from redis.exceptions import WatchError


FEATURE_COLUMNS = ("type", "amount", "oldbalanceOrg", "amount_ratio", "dest_prev_count")
TYPES = {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"}
PREDICT_TYPES = {"TRANSFER", "CASH_OUT"}


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)


def validate_transaction(tx):
    """Validate before updating any history; this rejection policy is a proposal."""
    if not isinstance(tx, dict):
        raise ValueError("Transaction must be an object")
    if tx.get("schema_version") != "1.0":
        raise ValueError("schema_version must be 1.0")
    if not isinstance(tx.get("tx_id"), str) or not re.fullmatch(r"paysim-v1:[1-9][0-9]*", tx["tx_id"]):
        raise ValueError("tx_id must be paysim-v1:<positive original row number>")
    if type(tx.get("step")) is not int or tx["step"] < 1:
        raise ValueError("step must be a positive integer")
    for field in ("nameOrig", "nameDest"):
        if not isinstance(tx.get(field), str) or not tx[field].strip():
            raise ValueError(field + " must be a nonempty string")
    if not isinstance(tx.get("type"), str) or tx["type"] not in TYPES:
        raise ValueError("Unsupported transaction type")
    for field in ("amount", "oldbalanceOrg"):
        value = tx.get(field)
        if type(value) not in (int, float):
            raise ValueError(field + " must be a finite nonnegative JSON number")
        try:
            valid = math.isfinite(value) and value >= 0
        except OverflowError:
            valid = False
        if not valid:
            raise ValueError(field + " must be a finite nonnegative JSON number")


def make_features(tx, previous_count):
    """JSON-friendly null; the model adapter converts null to numeric NaN."""
    ratio = tx["amount"] / tx["oldbalanceOrg"] if tx["oldbalanceOrg"] else None
    if ratio is not None and not math.isfinite(ratio):
        raise ValueError("amount_ratio overflow")
    return dict(zip(FEATURE_COLUMNS, (
        tx["type"], float(tx["amount"]), float(tx["oldbalanceOrg"]), ratio, previous_count,
    )))


class DestinationHistory:
    def __init__(self, client, run_id):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", run_id):
            raise ValueError("run_id must use 1-80 letters, digits, underscores or hyphens")
        self.client = client
        self.prefix = "fds:state:" + run_id
        self.ready_key = self.prefix + ":ready"

    def metadata(self):
        raw = self.client.get(self.ready_key)
        if raw is None:
            raise RuntimeError("Initialize this run before processing transactions")
        return json.loads(raw)

    def process(self, tx, predict):
        """Return durable cached result; count/result/ordering marker commit together.

        Keep Kafka partition processing sequential. Per-destination ordering is
        also checked here; WATCH alone cannot restore reordered input.
        """
        validate_transaction(tx)
        metadata = self.metadata()
        if tx["step"] <= metadata["through_step"]:
            raise ValueError("Transaction overlaps the initialized history")
        fingerprint = hashlib.sha256(encode(tx).encode()).hexdigest()
        digest = hashlib.sha256(tx["tx_id"].encode()).hexdigest()
        dest = hashlib.sha256(tx["nameDest"].encode()).hexdigest()
        done_key = self.prefix + ":done:" + digest
        count_key = self.prefix + ":dest:" + dest
        row_number = int(tx["tx_id"].split(":")[1])
        order = [tx["step"], row_number]

        for _ in range(16):
            with self.client.pipeline() as pipe:
                try:
                    pipe.watch(done_key, count_key)
                    cached = pipe.get(done_key)
                    if cached is not None:
                        saved = json.loads(cached)
                        if saved["fingerprint"] != fingerprint:
                            raise ValueError("Same tx_id has different transaction contents")
                        return saved["result"]
                    state = pipe.get(count_key)
                    if state is None:
                        previous = int(pipe.hget(metadata["seed_key"], tx["nameDest"]) or 0)
                    else:
                        state = json.loads(state)
                        if order <= state["last_order"]:
                            raise ValueError("Out-of-order transaction for this destination")
                        previous = state["count"]
                    features = make_features(tx, previous)
                    result = {"tx_id": tx["tx_id"], "features": features,
                              "status": "not_evaluated", "prediction": None}
                    if tx["type"] in PREDICT_TYPES:
                        # tx_id and account IDs are deliberately not model features.
                        model_features = dict(features)
                        if model_features["amount_ratio"] is None:
                            model_features["amount_ratio"] = float("nan")
                        prediction = predict(model_features)
                        result.update(status="evaluated", prediction=prediction)
                    saved = encode({"fingerprint": fingerprint, "result": result})
                    pipe.multi()
                    pipe.set(count_key, encode({"count": previous + 1, "last_order": order}))
                    pipe.set(done_key, saved)
                    pipe.execute()
                    return result
                except WatchError:
                    continue
        raise RuntimeError("Concurrent updates; retry the same transaction without committing its offset")
