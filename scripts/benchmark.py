"""Run the same input with 1/2/4 Docker workers. Requires project Python deps.

Includes group rebalance/startup overhead; not a steady-state capacity claim.
Uses a new account namespace per run, retains benchmark results and restores one worker.
"""
import argparse
import csv
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fds.replay import replay
from fds.storage import connection


def scale(count):
    subprocess.run(['docker', 'compose', '--profile', 'runtime', 'up', '-d', '--no-deps',
                    '--scale', f'worker={count}', 'worker'], check=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('csv')
    p.add_argument('--rows', type=int, default=500)
    a = p.parse_args()
    records = []
    try:
        for count in [1, 2, 4]:
            scale(count)
            prefix = 'bench-'+uuid.uuid4().hex[:12]
            started = time.monotonic()
            sent = replay(a.csv, a.rows, 0, prefix, prefix)
            while time.monotonic()-started < 180:
                with connection() as conn, conn.cursor() as cur:
                    cur.execute('SELECT COUNT(*) AS n FROM fds_results WHERE transaction_id LIKE %s',
                                (prefix+':%',))
                    done = cur.fetchone()['n']
                if done == sent:
                    break
                time.sleep(.3)
            else:
                raise RuntimeError('Benchmark timed out; inspect worker logs')
            seconds = time.monotonic()-started
            result = dict(workers=count, rows=sent, seconds=round(seconds, 3),
                          transactions_per_second=round(sent/seconds, 3), namespace=prefix,
                          cpu_note=os.cpu_count())
            records.append(result)
            print(result, flush=True)
    finally:
        scale(1)
        if records:
            path = Path('local-results')/f'benchmark-{int(time.time())}.csv'
            path.parent.mkdir(exist_ok=True)
            with path.open('w', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=list(records[0]))
                writer.writeheader()
                writer.writerows(records)
            print(f'Benchmark saved: {path}; includes rebalance overhead', flush=True)


if __name__ == '__main__':
    main()
