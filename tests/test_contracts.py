import json
import unittest
from pathlib import Path

from fds.contracts import InvalidTransaction, Transaction, from_csv

SAMPLE = Path(__file__).resolve().parents[1]/'examples/transaction.json'


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.data = json.loads(SAMPLE.read_text())

    def test_sample_and_canonical_amount(self):
        self.data['amount'] = '30000'
        self.assertEqual(Transaction.parse(self.data).amount, '30000.00')

    def test_paysim_scientific_notation_normalized_without_rounding(self):
        row = dict(step='1', nameOrig='C1', nameDest='C2', type='TRANSFER', amount='1.0E7', oldbalanceOrg='2E7')
        self.assertEqual(from_csv(row, 'source', 1).amount, '10000000.00')
        with self.assertRaises(InvalidTransaction):
            from_csv({**row, 'amount': '1.001'}, 'source', 2)

    def test_labels_and_unexpected_fields_rejected(self):
        self.data['isFraud'] = 1
        with self.assertRaises(InvalidTransaction):
            Transaction.parse(self.data)

    def test_invalid_values(self):
        for field, value in [('step', True), ('step', -1), ('amount', 'NaN'),
                             ('amount', '1.001'), ('amount', '-1'), ('amount', 10),
                             ('transaction_type', 'UNKNOWN'), ('transaction_id', 'bad id')]:
            with self.subTest(field=field, value=value), self.assertRaises(InvalidTransaction):
                Transaction.parse({**self.data, field: value})

    def test_schema_fields_match_runtime(self):
        schema = json.loads((SAMPLE.parents[1]/'schemas/transaction.schema.json').read_text())
        self.assertEqual(set(schema['required']), set(Transaction.__dataclass_fields__))

    def test_digest_stable_and_payload_sensitive(self):
        first = Transaction.parse(self.data)
        self.assertEqual(first.digest(), Transaction.parse(dict(reversed(list(self.data.items())))).digest())
        self.assertNotEqual(first.digest(), Transaction.parse({**self.data, 'amount': '42.00'}).digest())
