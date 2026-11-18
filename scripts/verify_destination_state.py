"""Real Redis + test SQLite DB; disposable namespace and fake predictor.

Run from repository root: python -m scripts.verify_destination_state
Never modifies the test379-v1 demo run or flushes the database.
"""

import math
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from services.state.destination_history import DestinationHistory
from services.state.init_history import initialize
from services.state.redis_client import create_redis_client
from scripts.state_test_repository import TestRepository


def verify(client):
    client.ping()  # Fail before creating a namespace if Redis is unavailable.
    run_id = "smoke-" + uuid4().hex
    store = DestinationHistory(client, run_id)
    predictions = []

    def fake_predict(features):
        predictions.append(features)
        return {"risk_score": 0.75, "is_suspicious": True}

    def tx(number, **changes):
        value = dict(schema_version="1.0", tx_id="paysim-v1:" + str(number),
                     step=379, nameOrig="Csender", nameDest="Cdest",
                     type="TRANSFER", amount=181.0, oldbalanceOrg=181.0)
        value.update(changes)
        return value

    repository = None
    try:
        with TemporaryDirectory() as directory:
            path = Path(directory) / "counts.csv"
            path.write_text("nameDest,count\nCdest,7\n", encoding="utf-8")
            initialize(client, path, run_id)
            repository = TestRepository(Path(directory) / "recovery.sqlite")
            first = store.process(tx(1), fake_predict, repository)
            assert first["features"]["dest_prev_count"] == 7
            assert store.process(tx(1), fake_predict, repository) == first and len(predictions) == 1
            print("PASS initial count, duplicate reuse, no duplicate prediction")

            skipped = store.process(tx(2, type="PAYMENT"), fake_predict, repository)
            assert skipped["status"] == "not_evaluated" and len(predictions) == 1
            initialize(client, path, run_id)
            restarted = DestinationHistory(client, run_id)
            result = restarted.process(tx(3, oldbalanceOrg=0.0), fake_predict, repository)
            assert result["features"]["dest_prev_count"] == 9
            assert result["features"]["amount_ratio"] is None
            assert math.isnan(predictions[-1]["amount_ratio"])
            print("PASS all-type counting, restart/reinitialize, JSON null -> model NaN")

            try:
                store.process(tx(3, amount=99.0, oldbalanceOrg=0.0), fake_predict, repository)
            except ValueError:
                pass
            else:
                raise AssertionError("Conflicting tx_id was accepted")

            def fail(features):
                raise RuntimeError("simulated model failure")

            try:
                store.process(tx(4), fail, repository)
            except RuntimeError:
                pass
            else:
                raise AssertionError("Model failure was swallowed")
            retried = store.process(tx(4), fake_predict, repository)
            assert retried["features"]["dest_prev_count"] == 10
            print("PASS conflicting ID rejected, model failure retries without count loss")

            repository.lose_response = True
            before = len(predictions)
            try:
                store.process(tx(5), fake_predict, repository)
            except ConnectionError:
                pass
            else:
                raise AssertionError("Lost DB response was swallowed")
            assert store.read("Cdest")["count"] == 11
            repository.lose_response = False
            store.process(tx(5), fake_predict, repository)
            assert store.read("Cdest")["count"] == 12
            assert len(predictions) == before + 1
            # Losing the Redis count must recover the LATEST DB checkpoint,
            # even when Kafka redelivers an older already-committed transaction.
            client.delete(store._count_key("Cdest"))
            assert store.process(tx(1), fake_predict, repository) == first
            assert store.read("Cdest")["count"] == 12
            assert store.read("Cdest")["last_tx_id"] == "paysim-v1:5"
            print("PASS DB commit/response loss recovery, no repeated model call, latest count rebuilt")
    finally:
        if repository is not None:
            repository.close()
        # Only the cryptographically unique smoke run's keys, never FLUSHDB.
        for key in client.scan_iter(match=store.prefix + ":*", count=100):
            client.unlink(key)


if __name__ == "__main__":
    connection = create_redis_client()
    try:
        verify(connection)
    finally:
        connection.close()
