"""State transitions against an in-memory Redis emulator, not a real server."""

import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from zipfile import ZipFile

import fakeredis

from services.state.destination_history import DestinationHistory, FEATURE_COLUMNS
from services.state.init_history import initialize
from scripts.state_test_repository import TestRepository


class DestinationHistoryTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "counts.csv"
        self.path.write_text("nameDest,count\nCdest,7\nMother,2\n", encoding="utf-8")
        self.client = fakeredis.FakeRedis(decode_responses=True)
        self.addCleanup(self.client.close)
        initialize(self.client, self.path, "test")
        self.store = DestinationHistory(self.client, "test")
        self.repository = TestRepository(Path(self.directory.name) / "recovery.sqlite")
        self.addCleanup(self.repository.close)
        self.predict = Mock(return_value={"risk_score": 0.8, "is_suspicious": True})

    def tx(self, number=10, **overrides):
        value = dict(schema_version="1.0", tx_id="paysim-v1:" + str(number),
                     step=379, nameOrig="Corig", nameDest="Cdest",
                     type="TRANSFER", amount=181.0, oldbalanceOrg=181.0)
        value.update(overrides)
        return value

    def process(self, number=10, **overrides):
        return self.store.process(self.tx(number, **overrides), self.predict, self.repository)

    def test_previous_count_excludes_current_and_only_five_features(self):
        result = self.process()
        self.assertEqual(result["features"]["dest_prev_count"], 7)
        self.assertEqual(result["features"]["amount_ratio"], 1.0)
        self.assertEqual(tuple(self.predict.call_args.args[0]), FEATURE_COLUMNS)
        self.assertEqual(self.process(11)["features"]["dest_prev_count"], 8)

    def test_unknown_destination_starts_at_zero(self):
        self.assertEqual(self.process(nameDest="Cnew")["features"]["dest_prev_count"], 0)

    def test_zero_balance_is_json_null(self):
        result = self.process(oldbalanceOrg=0.0)
        self.assertIsNone(result["features"]["amount_ratio"])
        self.assertIn('"amount_ratio": null', json.dumps(result, allow_nan=False))
        self.assertTrue(math.isnan(self.predict.call_args.args[0]["amount_ratio"]))

    def test_all_other_types_increment_without_model_prediction(self):
        for number, kind in enumerate(("PAYMENT", "CASH_IN", "DEBIT"), 10):
            result = self.process(number, type=kind)
            self.assertEqual(result["status"], "not_evaluated")
            self.assertIsNone(result["prediction"])
        self.predict.assert_not_called()
        self.assertEqual(self.process(13, type="CASH_OUT")["features"]["dest_prev_count"], 10)

    def test_duplicate_returns_cached_result_without_prediction_or_increment(self):
        first = self.process()
        self.assertEqual(self.process(), first)
        self.predict.assert_called_once()
        self.assertEqual(self.process(11)["features"]["dest_prev_count"], 8)

    def test_same_id_different_contents_is_rejected(self):
        self.process()
        with self.assertRaisesRegex(ValueError, "different transaction"):
            self.process(amount=182.0)
        self.assertEqual(self.process(11)["features"]["dest_prev_count"], 8)

    def test_predictor_failure_can_retry_without_losing_count(self):
        self.predict.side_effect = RuntimeError("model failed")
        with self.assertRaises(RuntimeError):
            self.process()
        self.predict.side_effect = None
        self.assertEqual(self.process()["features"]["dest_prev_count"], 7)

    def test_restart_and_reinitialize_preserve_live_count(self):
        self.process()
        initialize(self.client, self.path, "test")
        restarted = DestinationHistory(self.client, "test")
        self.assertEqual(restarted.process(self.tx(11), self.predict, self.repository)["features"]["dest_prev_count"], 8)

    def test_different_snapshot_cannot_overwrite_active_run(self):
        self.path.write_text("nameDest,count\nCdest,999\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "different snapshot"):
            initialize(self.client, self.path, "test")

    def test_overlap_and_out_of_order_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "overlaps"):
            self.process(step=378)
        self.process(11)
        with self.assertRaisesRegex(ValueError, "Out-of-order"):
            self.process(10)

    def test_bad_input_does_not_increment(self):
        for fields in ({"amount": "181"}, {"oldbalanceOrg": -1},
                       {"amount": float("nan")}, {"amount": True},
                       {"step": True}, {"type": "UNKNOWN"}, {"nameDest": ""}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.process(**fields)
        self.assertEqual(self.process()["features"]["dest_prev_count"], 7)

    def test_uninitialized_run_cannot_process(self):
        with self.assertRaisesRegex(RuntimeError, "Initialize"):
            DestinationHistory(self.client, "empty").process(self.tx(), self.predict, self.repository)

    def test_zip_and_duplicate_snapshot_validation(self):
        zipped = Path(self.directory.name) / "counts.zip"
        with ZipFile(zipped, "w") as archive:
            archive.write(self.path, "counts.csv")
        metadata = initialize(self.client, zipped, "zip")
        self.assertEqual(metadata["accounts"], 2)
        self.assertEqual(metadata["total_count"], 9)
        self.path.write_text("nameDest,count\nCdest,1\nCdest,2\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            initialize(self.client, self.path, "duplicate", batch_size=1)
        self.assertFalse(self.client.exists("fds:state:duplicate:ready"))
        self.assertEqual(self.client.keys("fds:state:duplicate:seed:*"), [])

    def test_db_conflict_retries_using_new_count(self):
        other = DestinationHistory(self.client, "test")
        def concurrent(features):
            other.process(self.tx(9), lambda values: {"risk_score": 0.1}, self.repository)
            return {"risk_score": 0.8}
        calls = []
        def predict(features):
            calls.append(features["dest_prev_count"])
            if len(calls) == 1:
                return concurrent(features)
            return {"risk_score": 0.8}
        result = self.store.process(self.tx(10), predict, self.repository)
        self.assertEqual(calls, [7, 8])
        self.assertEqual(result["features"]["dest_prev_count"], 8)

    def test_database_failure_rolls_back_result_and_does_not_change_redis(self):
        self.repository.fail_before_commit = True
        with self.assertRaisesRegex(RuntimeError, "DB failure"):
            self.process()
        self.assertIsNone(self.repository.get("test", "paysim-v1:10"))
        self.assertIsNone(self.repository.latest("test", "Cdest"))
        self.assertIsNone(self.store.read("Cdest"))
        self.repository.fail_before_commit = False
        self.assertEqual(self.process()["features"]["dest_prev_count"], 7)

    def test_lost_database_response_recovers_without_rerunning_model(self):
        self.repository.lose_response = True
        with self.assertRaises(ConnectionError):
            self.process()
        self.assertIsNotNone(self.repository.get("test", "paysim-v1:10"))
        self.assertIsNone(self.store.read("Cdest"))
        self.repository.lose_response = False
        self.process()
        self.predict.assert_called_once()
        self.assertEqual(self.store.read("Cdest")["count"], 8)

    def test_redis_failure_after_db_commit_recovers_using_committed_result(self):
        from unittest.mock import patch
        with patch.object(self.store, "sync", side_effect=ConnectionError("Redis unavailable")):
            with self.assertRaises(ConnectionError):
                self.process()
        self.assertIsNotNone(self.repository.get("test", "paysim-v1:10"))
        self.assertIsNone(self.store.read("Cdest"))
        # Reopen a file-backed DB to model a fresh worker, not an in-memory result cache.
        self.repository.close()
        self.repository = TestRepository(Path(self.directory.name) / "recovery.sqlite")
        self.addCleanup(self.repository.close)
        self.store = DestinationHistory(self.client, "test")
        result = self.process()
        self.predict.assert_called_once()
        self.assertEqual(result["features"]["dest_prev_count"], 7)
        self.assertEqual(self.store.read("Cdest")["count"], 8)

    def test_retry_after_sync_does_not_increment_again(self):
        self.process()
        for _ in range(3):
            self.process()
        self.assertEqual(self.store.read("Cdest")["count"], 8)
        self.predict.assert_called_once()

    def test_missing_redis_count_is_rebuilt_before_next_transaction(self):
        self.process()
        self.client.delete(self.store._count_key("Cdest"))
        self.assertEqual(self.process(11)["features"]["dest_prev_count"], 8)
        self.assertEqual(self.store.read("Cdest")["count"], 9)

    def test_old_duplicate_restores_latest_checkpoint_and_never_regresses(self):
        old = self.process(10)
        self.process(11)
        self.client.delete(self.store._count_key("Cdest"))
        self.assertEqual(self.process(10), old)
        self.assertEqual(self.store.read("Cdest")["count"], 9)
        self.assertEqual(self.store.read("Cdest")["last_tx_id"], "paysim-v1:11")
        self.assertEqual(self.predict.call_count, 2)

    def test_recovery_for_unscored_transaction_is_also_durable(self):
        self.repository.lose_response = True
        with self.assertRaises(ConnectionError):
            self.process(type="PAYMENT")
        self.repository.lose_response = False
        self.assertEqual(self.process(type="PAYMENT")["status"], "not_evaluated")
        self.assertEqual(self.store.read("Cdest")["count"], 8)
        self.predict.assert_not_called()

    def test_inconsistent_cache_ahead_of_database_stops_processing(self):
        self.process()
        checkpoint = self.store.read("Cdest")
        checkpoint.update(count=100, last_order=[400, 100], last_tx_id="paysim-v1:100")
        self.client.set(self.store._count_key("Cdest"), json.dumps(checkpoint))
        with self.assertRaisesRegex(RuntimeError, "ahead"):
            self.process()

    def test_snapshot_mismatch_does_not_update_cache(self):
        self.process()
        checkpoint = self.repository.latest("test", "Cdest")["history"]
        checkpoint["snapshot_sha256"] = "wrong-snapshot"
        with self.assertRaisesRegex(ValueError, "different run"):
            self.store.sync(checkpoint)

    def test_missing_initial_hash_does_not_silently_start_at_zero(self):
        self.client.delete(self.store.metadata()["seed_key"])
        with self.assertRaisesRegex(RuntimeError, "Initial history is missing"):
            self.process()
        self.predict.assert_not_called()


if __name__ == "__main__":
    unittest.main()
