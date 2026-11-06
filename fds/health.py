import sys
import time
from pathlib import Path


def beat(service):
    Path(f'/tmp/fds-{service}-heartbeat').touch()


if __name__ == '__main__':
    path = Path(f'/tmp/fds-{sys.argv[1]}-heartbeat')
    sys.exit(0 if path.is_file() and time.time()-path.stat().st_mtime < 90 else 1)
