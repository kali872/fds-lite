"""Generate explicitly synthetic software-test data; never label this as PaySim."""
import argparse
import csv
import random
from pathlib import Path


def generate(path, rows=12000):
    rng = random.Random(42)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=['step', 'type', 'amount', 'nameOrig', 'nameDest', 'oldbalanceOrg', 'isFraud'])
        writer.writeheader()
        for i in range(rows):
            kind = rng.choice(['TRANSFER', 'CASH_OUT', 'PAYMENT', 'DEBIT', 'CASH_IN'])
            amount = round(rng.uniform(1, 300000), 2)
            writer.writerow(dict(step=1 + i // 200, type=kind, amount=f'{amount:.2f}',
                nameOrig=f'C{i % 80:05d}', nameDest=f'C{1000+i % 100:05d}',
                oldbalanceOrg=f'{amount*2:.2f}',
                isFraud=int(kind in ['TRANSFER', 'CASH_OUT'] and amount > 190000)))
    print(f'SYNTHETIC SOFTWARE DEMO ONLY: {rows} rows -> {path}', flush=True)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', default='/data/demo.csv')
    p.add_argument('--rows', type=int, default=12000)
    a = p.parse_args()
    generate(a.output, a.rows)
