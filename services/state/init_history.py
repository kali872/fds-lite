"""Stream a CSV/ZIP snapshot into an unpublished seed, then publish once."""

import argparse
import csv
import hashlib
import io
import json
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4
from zipfile import ZipFile

from .destination_history import DestinationHistory, encode
from .redis_client import create_redis_client


@contextmanager
def csv_source(path):
    path = Path(path)
    if path.suffix.lower() == ".zip":
        with ZipFile(path) as archive:
            names = [n for n in archive.namelist() if not n.endswith("/")]
            if len(names) != 1 or not names[0].lower().endswith(".csv"):
                raise ValueError("ZIP must contain exactly one CSV file")
            with archive.open(names[0]) as stream:
                yield stream
    else:
        with path.open("rb") as stream:
            yield stream


def initialize(client, path, run_id, through_step=378, batch_size=2000):
    if type(through_step) is not int or through_step < 0 or batch_size < 1:
        raise ValueError("Invalid snapshot boundary or batch size")
    store = DestinationHistory(client, run_id)
    with csv_source(path) as stream:
        digest = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    checksum = digest.hexdigest()
    existing = client.get(store.ready_key)
    if existing:
        metadata = json.loads(existing)
        if metadata["sha256"] != checksum or metadata["through_step"] != through_step:
            raise ValueError("Run already initialized with a different snapshot; use a new run_id")
        return metadata  # Never overwrite live counts on restart.

    seed_key = store.prefix + ":seed:" + uuid4().hex
    rows = total = 0
    published = False
    try:
        with csv_source(path) as stream:
            reader = csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
            if reader.fieldnames != ["nameDest", "count"]:
                raise ValueError("Expected CSV columns: nameDest,count")
            batch = {}
            for row in reader:
                account = row["nameDest"]
                raw = row["count"]
                if not account or not raw or not raw.isascii() or not raw.isdecimal():
                    raise ValueError("Invalid snapshot row at line " + str(reader.line_num))
                value = int(raw)
                if value > 2**63 - 1:
                    raise ValueError("Snapshot count exceeds signed 64-bit range")
                rows += 1
                total += value
                batch[account] = value
                if rows % batch_size == 0:
                    client.hset(seed_key, mapping=batch)
                    batch.clear()
            if batch:
                client.hset(seed_key, mapping=batch)
        if rows == 0 or client.hlen(seed_key) != rows:
            raise ValueError("Snapshot is empty or has duplicate destinations")
        metadata = {"seed_key": seed_key, "sha256": checksum,
                    "through_step": through_step, "accounts": rows, "total_count": total}
        published = bool(client.set(store.ready_key, encode(metadata), nx=True))
        if not published:
            winner = store.metadata()
            if winner["sha256"] != checksum or winner["through_step"] != through_step:
                raise ValueError("Another initializer published a different snapshot")
            return winner
        return metadata
    finally:
        if not published:
            # SET may have succeeded even when its response was lost. Check
            # before cleanup; if Redis is unavailable, leave an orphan safely.
            ready = client.get(store.ready_key)
            if not ready or json.loads(ready)["seed_key"] != seed_key:
                client.unlink(seed_key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--through-step", type=int, default=378)
    args = parser.parse_args()
    client = create_redis_client()
    try:
        print(encode(initialize(client, args.path, args.run_id, args.through_step)))
    finally:
        client.close()


if __name__ == "__main__":
    main()
