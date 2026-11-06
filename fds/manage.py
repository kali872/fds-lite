import argparse
import json

from .broker import ensure_topic
from .storage import initialize, recent_results, stats

if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('command', choices=['init-db', 'init-topic', 'stats', 'results'])
    p.add_argument('--limit', type=int, default=20)
    a = p.parse_args()
    if a.command == 'init-db':
        initialize()
    elif a.command == 'init-topic':
        ensure_topic()
    elif a.command == 'stats':
        print(json.dumps(stats(), default=str, indent=2))
    else:
        print(json.dumps(recent_results(a.limit), indent=2))
