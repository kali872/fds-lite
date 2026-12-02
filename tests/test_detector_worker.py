"""Worker protocol/commit checks without a Kafka broker or trained model."""

import json
import math
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import fakeredis

from services.detector.worker import (
    DetectorWorker,
    HttpSink,
    OffsetBatcher,
    Settings,
    WorkerError,
    consume,
)
from services.state.destination_history import DestinationHistory
from services.state.init_history import initialize


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        path = Path(self.directory.name) / "counts.csv"
        path.write_text("nameDest,count\nCdest,7\n", encoding="utf-8")
        self.client = fakeredis.FakeRedis(decode_responses=True)
        self.addCleanup(self.client.close)
        initialize(self.client, path, "worker-test")
        self.state = DestinationHistory(self.client, "worker-test")
        self.predictor = Mock(threshold=0.7)
        self.predictor.predict.return_value = {"risk_score": 0.8, "is_suspicious": True}
        self.sink = Mock()
        self.worker = DetectorWorker(
            self.state, self.predictor, self.sink, "model-test"
        )

    def tx(self, number=10, **changes):
        tx = {
            "schema_version": "1.0",
            "tx_id": f"paysim-v1:{number}",
            "step": 379,
            "nameOrig": "Csender",
            "nameDest": "Cdest",
            "type": "TRANSFER",
            "amount": 181.0,
            "oldbalanceOrg": 181.0,
        }
        tx.update(changes)
        return json.dumps(tx).encode()

    def record(self, number=10, **changes):
        return SimpleNamespace(
            topic="fds.transactions",
            partition=2,
            offset=42,
            key=b"Cdest",
            value=self.tx(number, **changes),
        )

    def test_posts_new_api_contract_and_model_metadata(self):
        self.worker.handle(self.tx(), b"Cdest")
        body = self.sink.save.call_args.args[0]
        self.assertEqual(body["transaction"], json.loads(self.tx()))
        self.assertEqual(body["transaction"]["nameDest"], "Cdest")
        self.assertEqual(body["transaction"]["step"], 379)
        self.assertNotIn("orig_tx_count", body["transaction"])
        self.assertEqual(body["transaction"]["schema_version"], "1.0")
        self.assertNotIn("amount_ratio", body["transaction"])
        self.assertNotIn("dest_prev_count", body["transaction"])
        self.assertEqual(self.predictor.predict.call_args.args[0]["dest_prev_count"], 7)
        detection = body["detection"]
        self.assertEqual(detection["tx_id"], body["transaction"]["tx_id"])
        self.assertEqual(detection["threshold"], 0.7)
        self.assertEqual(detection["model_version"], "model-test")
        self.assertTrue(detection["processed_at"].endswith("Z"))

    def test_zero_balance_is_nan_for_model_and_only_raw_values_go_to_api(self):
        result = self.worker.handle(self.tx(oldbalanceOrg=0.0), b"Cdest")
        self.assertIsNone(result["features"]["amount_ratio"])
        self.assertTrue(
            math.isnan(self.predictor.predict.call_args.args[0]["amount_ratio"])
        )
        self.assertEqual(
            self.sink.save.call_args.args[0]["transaction"],
            json.loads(self.tx(oldbalanceOrg=0.0)),
        )
        self.assertNotIn("tx_id", self.predictor.predict.call_args.args[0])

    def test_skip_updates_history_but_never_fabricates_api_detection(self):
        commit = Mock()
        consume([self.record(type="PAYMENT")], self.worker, commit)
        self.sink.save.assert_not_called()
        self.predictor.predict.assert_not_called()
        commit.assert_called_once_with("fds.transactions", 2, 43)
        self.worker.handle(self.tx(11), b"Cdest")
        self.assertEqual(self.predictor.predict.call_args.args[0]["dest_prev_count"], 8)

    def test_commit_happens_only_after_api_success(self):
        events = []
        self.sink.save.side_effect = lambda body: events.append("stored")
        consume([self.record()], self.worker, lambda *args: events.append(args))
        self.assertEqual(events, ["stored", ("fds.transactions", 2, 43)])

    def test_api_failure_keeps_offset_uncommitted_and_retry_reuses_prediction(self):
        self.sink.save.side_effect = WorkerError("HTTP failure")
        commit = Mock()
        with self.assertRaises(WorkerError):
            consume([self.record()], self.worker, commit)
        commit.assert_not_called()
        first = self.sink.save.call_args.args[0]
        self.sink.save.side_effect = None
        consume([self.record()], self.worker, commit)
        self.predictor.predict.assert_called_once()
        self.assertEqual(first, self.sink.save.call_args.args[0])
        commit.assert_called_once_with("fds.transactions", 2, 43)

    def test_invalid_key_stops_before_state_change(self):
        commit = Mock()
        for key in (None, b"Cwrong"):
            record = self.record()
            record.key = key
            with self.assertRaises((ValueError, TypeError)):
                consume([record], self.worker, commit)
        self.predictor.predict.assert_not_called()
        commit.assert_not_called()
        self.worker.handle(self.tx(), b"Cdest")
        self.assertEqual(
            self.predictor.predict.call_args.args[0]["dest_prev_count"], 7
        )

    def test_invalid_json_and_nan_do_not_commit(self):
        commit = Mock()
        for value in (b'{"amount": NaN}', b"not-json", b"[]"):
            record = self.record()
            record.value = value
            with self.assertRaises((ValueError, TypeError)):
                consume([record], self.worker, commit)
        commit.assert_not_called()

    def test_predicted_failure_does_not_increment_or_commit(self):
        self.predictor.predict.side_effect = RuntimeError("model failure")
        commit = Mock()
        with self.assertRaises(RuntimeError):
            consume([self.record()], self.worker, commit)
        commit.assert_not_called()
        self.predictor.predict.side_effect = None
        self.worker.handle(self.tx(), b"Cdest")
        self.assertEqual(
            self.predictor.predict.call_args.args[0]["dest_prev_count"], 7
        )

    def test_cached_prediction_keeps_original_model_identity(self):
        self.sink.save.side_effect = WorkerError("HTTP failure")
        with self.assertRaises(WorkerError):
            self.worker.handle(self.tx(), b"Cdest")
        old_payload = self.sink.save.call_args.args[0]
        new_predictor = Mock(threshold=0.9)
        sink = Mock()
        DetectorWorker(self.state, new_predictor, sink, "different-model").handle(
            self.tx(), b"Cdest"
        )
        new_predictor.predict.assert_not_called()
        self.assertEqual(sink.save.call_args.args[0], old_payload)

    def test_consumer_does_not_commit_ahead_or_continue_after_failure(self):
        self.sink.save.side_effect = [None, WorkerError("failed")]
        commit = Mock()
        second = self.record(11)
        second.partition, second.offset = 3, 100
        with self.assertRaises(WorkerError):
            consume([self.record(), second, self.record(12)], self.worker, commit)
        commit.assert_called_once_with("fds.transactions", 2, 43)
        self.assertEqual(self.predictor.predict.call_count, 2)

    # ---- batched commits: same safety rule, fewer Kafka round trips

    def test_batch_commits_once_with_latest_offset_per_partition(self):
        commit = Mock()
        batcher = OffsetBatcher(commit, max_records=3)
        records = [self.record(11), self.record(12), self.record(13)]
        for index, record in enumerate(records):
            record.offset = 42 + index
        consume(records, self.worker, batcher=batcher)
        commit.assert_called_once_with({("fds.transactions", 2): 45})

    def test_batch_flushes_remaining_records_when_input_ends(self):
        commit = Mock()
        batcher = OffsetBatcher(commit, max_records=50)
        consume([self.record(11)], self.worker, batcher=batcher)
        commit.assert_called_once_with({("fds.transactions", 2): 43})

    def test_batch_commits_finished_records_but_never_the_failed_one(self):
        self.sink.save.side_effect = [None, WorkerError("failed")]
        commit = Mock()
        first, second = self.record(11), self.record(12)
        first.offset, second.offset = 10, 11
        with self.assertRaises(WorkerError):
            consume([first, second], self.worker, batcher=OffsetBatcher(commit, max_records=50))
        commit.assert_called_once_with({("fds.transactions", 2): 11})

    def test_batch_flushes_when_the_time_limit_passes(self):
        now = [0.0]
        commit = Mock()
        batcher = OffsetBatcher(commit, max_records=50, max_seconds=0.2, clock=lambda: now[0])
        batcher.add("fds.transactions", 2, 5)
        commit.assert_not_called()
        now[0] = 0.25
        batcher.add("fds.transactions", 2, 6)
        commit.assert_called_once_with({("fds.transactions", 2): 6})

    def test_failed_commit_keeps_pending_offsets_for_the_next_try(self):
        commit = Mock(side_effect=[RuntimeError("broker down"), None])
        batcher = OffsetBatcher(commit, max_records=50)
        batcher.add("fds.transactions", 1, 9)
        with self.assertRaises(RuntimeError):
            batcher.flush()
        batcher.flush()
        self.assertEqual(commit.call_args.args[0], {("fds.transactions", 1): 9})

    def test_batch_settings_must_be_positive(self):
        with self.assertRaises(ValueError):
            OffsetBatcher(Mock(), max_records=0)
        with self.assertRaises(ValueError):
            OffsetBatcher(Mock(), max_seconds=0)


class HttpAndSettingsTests(unittest.TestCase):
    def test_storage_receipt_must_match_tx_id(self):
        response = Mock(status=200)
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.read.return_value = b'{"status":"STORED","tx_id":"different"}'
        with (
            patch("services.detector.worker.urlopen", return_value=response),
            self.assertRaises(WorkerError),
        ):
            HttpSink("http://localhost/api/data").save(
                {"detection": {"tx_id": "paysim-v1:1"}}
            )

    def _receipt(self, body):
        response = Mock(status=200)
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.read.return_value = body
        return response

    def test_already_stored_receipt_counts_as_stored(self):
        response = self._receipt(
            b'{"status":"ALREADY_STORED","tx_id":"paysim-v1:1"}'
        )
        with patch("services.detector.worker.urlopen", return_value=response):
            HttpSink("http://localhost/api/data").save(
                {"detection": {"tx_id": "paysim-v1:1"}}
            )

    def test_already_stored_receipt_must_match_tx_id(self):
        response = self._receipt(
            b'{"status":"ALREADY_STORED","tx_id":"different"}'
        )
        with (
            patch("services.detector.worker.urlopen", return_value=response),
            self.assertRaises(WorkerError),
        ):
            HttpSink("http://localhost/api/data").save(
                {"detection": {"tx_id": "paysim-v1:1"}}
            )

    def test_unknown_receipt_status_is_rejected(self):
        response = self._receipt(b'{"status":"REJECTED","tx_id":"paysim-v1:1"}')
        with (
            patch("services.detector.worker.urlopen", return_value=response),
            self.assertRaises(WorkerError),
        ):
            HttpSink("http://localhost/api/data").save(
                {"detection": {"tx_id": "paysim-v1:1"}}
            )

    def test_http_conflict_is_not_silently_acknowledged(self):
        with (
            patch(
                "services.detector.worker.urlopen",
                side_effect=HTTPError(
                    "http://localhost/api/data", 409, "Conflict", {}, None
                ),
            ),
            self.assertRaisesRegex(WorkerError, "409"),
        ):
            HttpSink("http://localhost/api/data").save(
                {"detection": {"tx_id": "paysim-v1:1"}}
            )

    def test_env_file_and_process_override(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text(
                "KAFKA_HOST_PORT=29092\nFDS_RUN_ID=demo\n", encoding="utf-8"
            )
            config = Settings.load(path, {"KAFKA_TOPIC": "custom.transactions"})
            self.assertEqual(config.bootstrap_servers, ("127.0.0.1:29092",))
            self.assertEqual(config.topic, "custom.transactions")
            self.assertEqual(config.group_id, "fds-detector-demo")


if __name__ == "__main__":
    unittest.main()
