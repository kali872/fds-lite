"""DB-first processing; repository is implemented by the Java HTTP API adapter.

Repository.get(run_id, tx_id) returns a committed record or None.
Repository.latest(run_id, nameDest) returns its latest committed record or None.
Repository.save(record) atomically stores input/result/recovery checkpoint and
advances the destination count only if previous_count matches its latest state.
For duplicate tx_id it returns the existing record; it must NEVER overwrite it.
StateConflict means the destination advanced concurrently; all other failures
propagate and must prevent the caller from committing a Kafka offset.
"""

import hashlib
from typing import Optional, Protocol

from .destination_history import PREDICT_TYPES, encode, make_features, validate_transaction


class StateConflict(RuntimeError):
    """A repository's optimistic destination-state check failed."""


class RecoveryRepository(Protocol):
    def get(self, run_id: str, tx_id: str) -> Optional[dict]: ...
    def latest(self, run_id: str, destination: str) -> Optional[dict]: ...
    def save(self, record: dict) -> dict: ...


def _checked_record(store, record, tx=None):
    """Validate a DB response before trusting it or updating Redis."""
    metadata = store.metadata()
    transaction = record["transaction"]
    validate_transaction(transaction)
    history = record["history"]
    fingerprint = hashlib.sha256(encode(transaction).encode()).hexdigest()
    if record["fingerprint"] != fingerprint:
        raise ValueError("Stored transaction fingerprint mismatch")
    if tx is not None and fingerprint != hashlib.sha256(encode(tx).encode()).hexdigest():
        raise ValueError("Same tx_id has different transaction contents")
    if (history["run_id"] != store.run_id or history["snapshot_sha256"] != metadata["sha256"]
            or history["nameDest"] != transaction["nameDest"]
            or history["last_tx_id"] != transaction["tx_id"]
            or history["last_order"] != [transaction["step"], int(transaction["tx_id"].split(":")[1])]
            or record["result"]["tx_id"] != transaction["tx_id"]):
        raise ValueError("Stored recovery state does not match transaction/run")
    previous = record["previous_count"]
    if type(previous) is not int or previous < 0 or type(history["count"]) is not int or history["count"] != previous + 1:
        raise ValueError("Stored recovery count mismatch")
    if record["result"]["features"] != make_features(transaction, previous):
        raise ValueError("Stored model features do not match recovery state")
    encode(record)  # Reject non-JSON/NaN records before any synchronization.
    return record


def _recover(store, repository, record, tx):
    record = _checked_record(store, record, tx)
    latest = repository.latest(store.run_id, tx["nameDest"])
    if latest is None:
        raise RuntimeError("DB result exists but its destination checkpoint is missing")
    latest = _checked_record(store, latest)
    if latest["history"]["nameDest"] != tx["nameDest"] or latest["history"]["count"] < record["history"]["count"]:
        raise ValueError("DB latest checkpoint is inconsistent")
    cached = store.sync(latest["history"])
    if cached["count"] != latest["history"]["count"]:
        raise RuntimeError("Redis is ahead of the DB; stop and reconcile")
    return record["result"]


def process_transaction(store, tx, predict, repository: RecoveryRepository):
    """Return only after DB persistence and Redis sync. Caller commits Kafka next.

    A lost HTTP response after commit is handled on redelivery via repository.get.
    Kafka key=nameDest and sequential partition processing are still required.
    """
    validate_transaction(tx)
    metadata = store.metadata()
    if tx["step"] <= metadata["through_step"]:
        raise ValueError("Transaction overlaps the initialized history")
    order = [tx["step"], int(tx["tx_id"].split(":")[1])]
    for _ in range(16):
        existing = repository.get(store.run_id, tx["tx_id"])
        if existing is not None:
            return _recover(store, repository, existing, tx)
        latest = repository.latest(store.run_id, tx["nameDest"])
        if latest is None:
            if store.read(tx["nameDest"]) is not None:
                raise RuntimeError("Redis state exists without a DB checkpoint; stop and reconcile")
            previous = store.seed_count(tx["nameDest"])
        else:
            latest = _checked_record(store, latest)
            if latest["history"]["nameDest"] != tx["nameDest"]:
                raise ValueError("DB returned a different destination")
            if order <= latest["history"]["last_order"]:
                raise ValueError("Out-of-order transaction for this destination")
            cached = store.sync(latest["history"])
            if cached["count"] != latest["history"]["count"]:
                raise RuntimeError("Redis is ahead of the DB; stop and reconcile")
            previous = cached["count"]
        features = make_features(tx, previous)
        result = {"tx_id": tx["tx_id"], "features": features,
                  "status": "not_evaluated", "prediction": None}
        if tx["type"] in PREDICT_TYPES:
            model_features = dict(features)
            if model_features["amount_ratio"] is None:
                model_features["amount_ratio"] = float("nan")
            result.update(status="evaluated", prediction=predict(model_features))
        record = {"transaction": dict(tx), "fingerprint": hashlib.sha256(encode(tx).encode()).hexdigest(),
                  "previous_count": previous, "result": result,
                  "history": {"run_id": store.run_id, "snapshot_sha256": metadata["sha256"],
                              "nameDest": tx["nameDest"], "count": previous + 1,
                              "last_order": order, "last_tx_id": tx["tx_id"]}}
        encode(record)
        try:
            saved = repository.save(record)
        except StateConflict:
            continue
        # Save may return an existing record after a duplicate-key race.
        return _recover(store, repository, saved, tx)
    raise RuntimeError("Concurrent DB updates; retry without committing Kafka offset")
