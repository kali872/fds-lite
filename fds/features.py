from decimal import Decimal

from .contracts import TYPES

FEATURES = ['amount', 'type_code', 'history_count', 'history_sum',
            'sender_balance_before', 'amount_balance_ratio', 'exhausts_balance']
FEATURE_VERSION = 'amount-type-history-prebalance-v2'
HISTORY_LIMIT = 100
STEP_WINDOW = 1


def feature_values(tx, history):
    """Previous processed records in the current hour-step; excludes current tx.

    Both offline training and online detection call this exact function.
    At most the previous 100 records are retained; no minute/second precision is inferred.
    """
    records = [r for r in history if tx.step - STEP_WINDOW < r['step'] <= tx.step]
    balance, amount = Decimal(tx.sender_balance_before), Decimal(tx.amount)
    return [float(amount), TYPES.index(tx.transaction_type), len(records),
            float(sum((Decimal(r['amount']) for r in records), Decimal(0))),
            float(balance), float(amount/max(balance, Decimal(1))), int(balance > 0 and amount >= balance)]


def next_history(tx, history):
    return (history + [dict(step=tx.step, amount=tx.amount, transaction_id=tx.transaction_id)])[-HISTORY_LIMIT:]
