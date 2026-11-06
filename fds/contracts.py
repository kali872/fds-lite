import hashlib
import json
import re
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation

TYPES = ['CASH_IN', 'CASH_OUT', 'DEBIT', 'PAYMENT', 'TRANSFER']
ID = re.compile(r'^[A-Za-z0-9_.:-]{1,128}$')
AMOUNT = re.compile(r'^[0-9]{1,16}(\.[0-9]{1,2})?$')


class InvalidTransaction(ValueError):
    pass


@dataclass(frozen=True)
class Transaction:
    schema_version: str
    transaction_id: str
    step: int
    sender_account_id: str
    receiver_account_id: str
    transaction_type: str
    amount: str
    sender_balance_before: str

    @classmethod
    def parse(cls, obj):
        required = set(cls.__dataclass_fields__)
        if not isinstance(obj, dict) or set(obj) != required:
            raise InvalidTransaction('Unexpected fields or missing fields')
        if obj['schema_version'] != '1.0':
            raise InvalidTransaction('Unsupported schema version')
        for name in ['transaction_id', 'sender_account_id', 'receiver_account_id']:
            if not isinstance(obj[name], str) or not ID.fullmatch(obj[name]):
                raise InvalidTransaction(f'Invalid {name}')
        if type(obj['step']) is not int or not 1 <= obj['step'] <= 1_000_000:
            raise InvalidTransaction('step must be a positive integer')
        if obj['transaction_type'] not in TYPES:
            raise InvalidTransaction('Unknown transaction type')
        normalized = dict(obj)
        for name in ['amount', 'sender_balance_before']:
            if not isinstance(obj[name], str) or not AMOUNT.fullmatch(obj[name]):
                raise InvalidTransaction(f'{name} must be a decimal string')
            normalized[name] = source_decimal(obj[name])
        return cls(**normalized)

    def json(self):
        return asdict(self)

    def digest(self):
        return hashlib.sha256(json.dumps(self.json(), sort_keys=True).encode()).hexdigest()


def source_decimal(value):
    # PaySim includes scientific notation such as 1.0E7. Normalize the source
    # representation without rounding; wire JSON always uses ordinary decimals.
    try:
        amount = Decimal(value)
        if (not amount.is_finite() or amount < 0 or amount >= Decimal('10000000000000000')
                or amount != amount.quantize(Decimal('.01'))):
            raise InvalidTransaction('Invalid source amount')
    except InvalidOperation as exc:
        raise InvalidTransaction('Invalid source amount') from exc
    return format(amount, '.2f')


def from_csv(row, dataset_id, row_number):
    return Transaction.parse(dict(schema_version='1.0', transaction_id=f'{dataset_id}:{row_number}',
        step=int(row['step']), sender_account_id=row['nameOrig'], receiver_account_id=row['nameDest'],
        transaction_type=row['type'], amount=source_decimal(row['amount']),
        sender_balance_before=source_decimal(row['oldbalanceOrg'])))
