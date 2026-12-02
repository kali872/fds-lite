"""PaySim reader checks against a tiny temporary CSV (row numbers must match the replayer)."""

import tempfile
import unittest
from pathlib import Path

from services.state.destination_history import validate_transaction
from services.web.paysim import PaySim, PaySimError

HEADER = "step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud\n"
ROWS = [
    # rows 1-2 belong to the history (step < 379), rows 3.. are the test section
    "1,PAYMENT,10.0,C1,100.0,90.0,M1,0,0,0,0",
    "378,TRANSFER,50.0,C2,500.0,450.0,C9,0,0,0,0",
    "379,PAYMENT,20.0,C3,100.0,80.0,M2,0,0,0,0",       # row 3
    "379,TRANSFER,1000.0,C4,1000.0,0.0,C10,0,0,1,0",    # row 4 (fraud)
    "380,CASH_OUT,30.0,C5,900.0,870.0,C11,0,0,0,0",     # row 5
    "380,TRANSFER,40.0,C6,800.0,760.0,C12,0,0,0,0",     # row 6
    "381,CASH_OUT,2000.0,C7,2000.0,0.0,C13,0,0,1,0",    # row 7 (fraud)
]


def make(tmp):
    path = Path(tmp) / "paysim.csv"
    path.write_text(HEADER + "\n".join(ROWS) + "\n")
    return PaySim(str(path))


class PaySimTests(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.ps = make(self._dir.name)

    def test_test_section_starts_at_first_row_with_step_379(self):
        self.assertEqual(self.ps.first_test_row, 3)

    def test_rows_use_replayer_row_numbers_and_valid_transactions(self):
        rows = list(self.ps.rows(0))
        self.assertEqual([r[0] for r in rows], [3, 4, 5, 6, 7])
        for row, tx, _ in rows:
            self.assertEqual(tx["tx_id"], "paysim-v1:%d" % row)
            validate_transaction(tx)
        self.assertEqual(rows[1][1]["nameDest"], "C10")
        self.assertEqual([r[2] for r in rows], [False, True, False, False, True])

    def test_rows_resume_after_a_given_row_and_respect_limit(self):
        self.assertEqual([r[0] for r in self.ps.rows(4)], [5, 6, 7])
        self.assertEqual([r[0] for r in self.ps.rows(0, limit=2)], [3, 4])
        self.assertEqual(list(self.ps.rows(7)), [])

    def test_next_model_row_filters_type_and_answer(self):
        self.assertEqual(self.ps.next_model_row(0, fraud=True)[0], 4)
        self.assertEqual(self.ps.next_model_row(4, fraud=True)[0], 7)
        self.assertEqual(self.ps.next_model_row(0, fraud=False)[0], 5)  # row 3 is a PAYMENT: not scored
        self.assertIsNone(self.ps.next_model_row(7, fraud=True))

    def test_preview_counts_answers_and_scored_rows(self):
        data = self.ps.preview(0, 10)
        self.assertEqual((data["total"], data["fraud"], data["targets"]), (5, 2, 4))
        self.assertEqual((data["first_row"], data["last_row"]), (3, 7))
        self.assertEqual((data["step_from"], data["step_to"]), (379, 381))
        self.assertEqual([f["row"] for f in data["frauds"]], [4, 7])
        self.assertFalse(data["head"][0]["scored"])

    def test_fraud_window_skips_ahead_to_rows_with_fraud(self):
        # frauds are rows 4 and 7: asking for 2 frauds within 3 rows must start right before row 4
        self.assertEqual(self.ps.fraud_window_after(0, 4, min_fraud=2), 3)
        # the window really holds both frauds
        data = self.ps.preview(3, 4)
        self.assertEqual(data["fraud"], 2)

    def test_fraud_window_none_when_not_enough_fraud(self):
        self.assertIsNone(self.ps.fraud_window_after(0, 3, min_fraud=2))   # rows 4 and 7 are 3 apart
        self.assertIsNone(self.ps.fraud_window_after(4, 10, min_fraud=2))  # only one fraud left

    def test_fraud_window_respects_resume_point(self):
        self.assertIsNone(self.ps.fraud_window_after(5, 10, min_fraud=2))

    def test_missing_file_is_reported_not_crashing(self):
        missing = PaySim(str(Path(self._dir.name) / "nope.csv"))
        self.assertFalse(missing.available())
        with self.assertRaises(PaySimError):
            list(missing.rows(0))


if __name__ == "__main__":
    unittest.main()
