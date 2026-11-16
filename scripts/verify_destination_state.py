"""Real Redis smoke test using a disposable namespace and a fake predictor.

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


def verify(client):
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

    try:
        with TemporaryDirectory() as directory:
            path = Path(directory) / "counts.csv"
            path.write_text("nameDest,count\nCdest,7\n", encoding="utf-8")
            initialize(client, path, run_id)
            first = store.process(tx(1), fake_predict)
            assert first["features"]["dest_prev_count"] == 7
            assert store.process(tx(1), fake_predict) == first and len(predictions) == 1
            print("PASS initial count, duplicate reuse, no duplicate prediction")

            skipped = store.process(tx(2, type="PAYMENT"), fake_predict)
            assert skipped["status"] == "not_evaluated" and len(predictions) == 1
            initialize(client, path, run_id)
            restarted = DestinationHistory(client, run_id)
            result = restarted.process(tx(3, oldbalanceOrg=0.0), fake_predict)
            assert result["features"]["dest_prev_count"] == 9
            assert result["features"]["amount_ratio"] is None
            assert math.isnan(predictions[-1]["amount_ratio"])
            print("PASS all-type counting, restart/reinitialize, JSON null -> model NaN")

            try:
                store.process(tx(3, amount=99.0, oldbalanceOrg=0.0), fake_predict)
            except ValueError:
                pass
            else:
                raise AssertionError("Conflicting tx_id was accepted")

            def fail(features):
                raise RuntimeError("simulated model failure")

            try:
                store.process(tx(4), fail)
            except RuntimeError:
                pass
            else:
                raise AssertionError("Model failure was swallowed")
            retried = store.process(tx(4), fake_predict)
            assert retried["features"]["dest_prev_count"] == 10
            print("PASS conflicting ID rejected, model failure retries without count loss")
    finally:
        # Only the cryptographically unique smoke run's keys, never FLUSHDB.
        for key in client.scan_iter(match=store.prefix + ":*", count=100):
            client.unlink(key)


if __name__ == "__main__":
    connection = create_redis_client()
    try:
        verify(connection)
    finally:
        connection.close()
