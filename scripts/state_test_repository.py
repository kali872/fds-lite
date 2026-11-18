"""SQLite repository ONLY for failure/smoke tests; not the Java HTTP adapter.

Provides actual atomic DB commits so tests do not pretend Redis is a database.
"""

import json
import sqlite3

from services.state.destination_history import encode
from services.state.durable_processing import StateConflict


class TestRepository:
    def __init__(self, path):
        self.connection = sqlite3.connect(str(path), isolation_level=None)
        self.connection.executescript("""
            CREATE TABLE IF NOT EXISTS records (
                run_id TEXT, tx_id TEXT, payload TEXT NOT NULL,
                PRIMARY KEY (run_id, tx_id)
            );
            CREATE TABLE IF NOT EXISTS latest (
                run_id TEXT, destination TEXT, payload TEXT NOT NULL,
                PRIMARY KEY (run_id, destination)
            );
        """)
        self.fail_before_commit = False
        self.lose_response = False

    def close(self):
        self.connection.close()

    def get(self, run_id, tx_id):
        row = self.connection.execute("SELECT payload FROM records WHERE run_id=? AND tx_id=?", (run_id, tx_id)).fetchone()
        return json.loads(row[0]) if row else None

    def latest(self, run_id, destination):
        row = self.connection.execute("SELECT payload FROM latest WHERE run_id=? AND destination=?", (run_id, destination)).fetchone()
        return json.loads(row[0]) if row else None

    def save(self, record):
        history = record["history"]
        run_id, destination = history["run_id"], history["nameDest"]
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            existing = self.get(run_id, record["transaction"]["tx_id"])
            if existing is not None:
                self.connection.execute("COMMIT")
                return existing
            previous = self.latest(run_id, destination)
            if previous is not None:
                old = previous["history"]
                if (old["count"] != record["previous_count"]
                        or old["last_order"] >= history["last_order"]
                        or old["snapshot_sha256"] != history["snapshot_sha256"]):
                    raise StateConflict("Destination checkpoint changed")
            payload = encode(record)
            self.connection.execute("INSERT INTO records VALUES (?,?,?)", (run_id, record["transaction"]["tx_id"], payload))
            if self.fail_before_commit:
                raise RuntimeError("simulated DB failure before commit")
            self.connection.execute("INSERT OR REPLACE INTO latest VALUES (?,?,?)", (run_id, destination, payload))
            self.connection.execute("COMMIT")
        except BaseException:
            self.connection.execute("ROLLBACK")
            raise
        if self.lose_response:
            raise ConnectionError("simulated lost HTTP response after commit")
        return record
