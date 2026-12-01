"""Checks for the web screen's pure logic (no Kafka, MySQL or Redis needed)."""

import re
import unittest

from services.state.destination_history import validate_transaction
from services.web import logic


class InjectionTests(unittest.TestCase):
    def test_injected_transactions_pass_worker_validation(self):
        for kind in ("suspicious", "normal"):
            tx, key = logic.build_injection(kind, step=500, now_ms=1000)
            validate_transaction(tx)
            self.assertEqual(key, tx["nameDest"])
            self.assertTrue(re.fullmatch(r"paysim-v1:[1-9][0-9]*", tx["tx_id"]))
            self.assertGreaterEqual(tx["step"], 379)

    def test_tx_id_is_far_above_paysim_rows_and_unique_per_call(self):
        a, _ = logic.build_injection("suspicious", 400, now_ms=1)
        b, _ = logic.build_injection("suspicious", 400, now_ms=2)
        self.assertNotEqual(a["tx_id"], b["tx_id"])
        self.assertGreater(int(a["tx_id"].split(":")[1]), 7_000_000)
        self.assertNotEqual(a["nameDest"], b["nameDest"])

    def test_step_never_falls_into_the_initialised_history(self):
        tx, _ = logic.build_injection("normal", 0, now_ms=5)
        self.assertEqual(tx["step"], 379)

    def test_unknown_scenario_is_rejected(self):
        with self.assertRaises(ValueError):
            logic.build_injection("other", 400)


class RateTests(unittest.TestCase):
    def test_rates_use_recent_window(self):
        samples = [(0, 0, 0), (1, 100, 40), (2, 200, 80), (3, 300, 120)]
        self.assertEqual(logic.rates(samples, window=2), (100.0, 40.0))

    def test_rates_with_too_few_samples(self):
        self.assertEqual(logic.rates([(0, 5, 5)]), (0.0, 0.0))

    def test_rates_never_negative(self):
        self.assertEqual(logic.rates([(0, 10, 10), (1, 5, 5)]), (0.0, 0.0))


class TraceTests(unittest.TestCase):
    TX = {"type": "TRANSFER", "amount": 2500000.0, "nameOrig": "C1", "nameDest": "M1"}
    CACHED = {
        "status": "evaluated",
        "features": {"dest_prev_count": 0, "amount_ratio": 1.0},
        "prediction": {"risk_score": 0.93, "threshold": 0.7, "is_suspicious": True},
    }

    def test_done_key_matches_worker_format(self):
        key = logic.done_key("run1", "paysim-v1:5")
        self.assertTrue(key.startswith("fds:state:run1:done:"))
        self.assertEqual(len(key.rsplit(":", 1)[1]), 64)

    def test_only_first_stage_done_right_after_sending(self):
        stages = logic.trace_stages(self.TX, None, None, None)
        self.assertEqual([s["done"] for s in stages], [True, False, False, False, False])

    def test_suspicious_trace_completes_with_alert_and_reasons(self):
        det = {"is_suspicious": 1}
        stages = logic.trace_stages(self.TX, self.CACHED, det, {"tx_id": "x"})
        self.assertTrue(all(s["done"] for s in stages))
        self.assertTrue(stages[2]["suspicious"])
        self.assertIn("처음 거래하는", stages[2]["reasons"][0])

    def test_normal_trace_has_no_alert(self):
        cached = {"status": "evaluated", "features": {"dest_prev_count": 3, "amount_ratio": 0.01},
                  "prediction": {"risk_score": 0.01, "threshold": 0.7, "is_suspicious": False}}
        stages = logic.trace_stages(self.TX, cached, {"is_suspicious": 0}, {"tx_id": "x"})
        self.assertFalse(stages[4]["done"])
        self.assertEqual(stages[2]["reasons"], [])

    def test_non_model_type_marks_model_stage_done_without_score(self):
        cached = {"status": "not_evaluated", "features": {"dest_prev_count": 1, "amount_ratio": 0.1}, "prediction": None}
        stages = logic.trace_stages(dict(self.TX, type="PAYMENT"), cached, None, None)
        self.assertTrue(stages[2]["done"])
        self.assertIsNone(stages[2]["score"])



class LoadTests(unittest.TestCase):
    def make(self):
        import random
        return logic.LoadGenerator(step=400, run_ms=1_800_000_000_000, rng=random.Random(7))

    def test_generated_transactions_are_valid_unique_and_ordered(self):
        gen = self.make()
        ids = []
        for _ in range(500):
            tx, key = gen.next()
            validate_transaction(tx)
            self.assertEqual(key, tx["nameDest"])
            ids.append(int(tx["tx_id"].split(":")[1]))
        self.assertEqual(ids, sorted(set(ids)))

    def test_load_ids_do_not_overlap_single_injection_ids(self):
        tx, _ = self.make().next()
        single, _ = logic.build_injection("normal", 400, now_ms=1_800_000_000_000)
        self.assertNotEqual(tx["tx_id"], single["tx_id"])
        self.assertGreater(int(tx["tx_id"].split(":")[1]), int(single["tx_id"].split(":")[1]))

    def test_destinations_are_reused_but_bounded(self):
        gen = self.make()
        dests = {gen.next()[0]["nameDest"] for _ in range(1000)}
        self.assertLess(len(dests), 700)
        self.assertGreater(len(dests), 1)

    def test_clamp_load_limits(self):
        self.assertEqual(logic.clamp_load(100, 1000), (100, 1000))
        for rate, count in ((0, 10), (5001, 10), (10, 0), (10, 20001), ("5", 10)):
            with self.assertRaises(ValueError):
                logic.clamp_load(rate, count)


if __name__ == "__main__":
    unittest.main()
