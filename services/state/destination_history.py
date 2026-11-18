"""Destination counts for the agreed PaySim v1 stream (standalone Redis).

Redis holds only a rebuildable count cache. The DB owns results and checkpoints.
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
        self.run_id = run_id
        self.client = client
        self.prefix = "fds:state:" + run_id
        self.ready_key = self.prefix + ":ready"

    def metadata(self):
        raw = self.client.get(self.ready_key)
        if raw is None:
            raise RuntimeError("Initialize this run before processing transactions")
        return json.loads(raw)

    def _count_key(self, destination):
        return self.prefix + ":dest:" + hashlib.sha256(destination.encode()).hexdigest()

    def seed_count(self, destination):
        metadata = self.metadata()
        if not self.client.exists(metadata["seed_key"]):
            raise RuntimeError("Initial history is missing; restore the snapshot first")
        return int(self.client.hget(metadata["seed_key"], destination) or 0)

    def read(self, destination):
        raw = self.client.get(self._count_key(destination))
        if raw is None:
            return None
        state = json.loads(raw)
        if state.get("source") != "db":
            raise RuntimeError("Legacy Redis-only state cannot be treated as DB-committed history")
        return state

    def sync(self, checkpoint):
        """Apply a DB checkpoint as an absolute count; never increment on replay."""
        metadata = self.metadata()
        if checkpoint["run_id"] != self.run_id or checkpoint["snapshot_sha256"] != metadata["sha256"]:
            raise ValueError("DB checkpoint belongs to a different run or initial snapshot")
        count = checkpoint["count"]
        order = checkpoint["last_order"]
        if type(count) is not int or count < 1 or len(order) != 2 or any(type(n) is not int for n in order):
            raise ValueError("Invalid DB checkpoint count/order")
        if order[0] <= metadata["through_step"] or order[1] < 1:
            raise ValueError("DB checkpoint overlaps the initial snapshot")
        key = self._count_key(checkpoint["nameDest"])
        desired = dict(checkpoint, source="db")
        for _ in range(16):
            with self.client.pipeline() as pipe:
                try:
                    pipe.watch(key)
                    raw = pipe.get(key)
                    if raw is not None:
                        current = json.loads(raw)
                        if current.get("source") != "db":
                            raise RuntimeError("Legacy Redis-only state needs explicit migration")
                        if current["count"] == count:
                            if current != desired:
                                raise ValueError("Conflicting DB checkpoints at the same count")
                            return current
                        if current["count"] > count:
                            if current["last_order"] <= order:
                                raise ValueError("Checkpoint count/order mismatch")
                            return current  # An older replay must not undo a newer checkpoint.
                        if current["last_order"] >= order:
                            raise ValueError("Checkpoint count/order mismatch")
                    pipe.multi()
                    pipe.set(key, encode(desired))
                    pipe.execute()
                    return desired
                except WatchError:
                    continue
        raise RuntimeError("Concurrent Redis synchronization; retry without committing Kafka offset")

    def process(self, tx, predict, repository):
        from .durable_processing import process_transaction
        return process_transaction(self, tx, predict, repository)
