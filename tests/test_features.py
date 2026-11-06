import json
import unittest
from pathlib import Path

from fds.contracts import Transaction
from fds.features import HISTORY_LIMIT, feature_values, next_history


class FeatureTests(unittest.TestCase):
    def setUp(self):
        obj = json.loads((Path(__file__).resolve().parents[1]/'examples/transaction.json').read_text())
        self.tx = Transaction.parse(obj)

    def test_prior_only_window_and_future_exclusion(self):
        history = [dict(step=0, amount='100.00'), dict(step=1, amount='20.00'),
                   dict(step=2, amount='999.00')]
        values = feature_values(self.tx, history)
        self.assertEqual(values[2:4], [1, 20.0])
        self.assertEqual(len(history), 3)

    def test_history_bounded_and_current_added_after_features(self):
        history = [dict(step=1, amount='1.00')]*HISTORY_LIMIT
        updated = next_history(self.tx, history)
        self.assertEqual(len(updated), HISTORY_LIMIT)
        self.assertEqual(updated[-1]['transaction_id'], self.tx.transaction_id)

    def test_pretransaction_balance_features(self):
        values = feature_values(self.tx, [])
        self.assertEqual(values[4:], [50000.0, .6, 0])
