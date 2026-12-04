"""Read real PaySim rows (with their ground-truth labels) straight from the CSV.

Row numbers match the replayer: the 1-based data row (header excluded), so tx_id
`paysim-v1:<row>` is the same transaction the Redis snapshot and GroundTruthData use.
The test section (step >= TEST_START_STEP) is read in file order, the same order
the replayer sends. Only the standard library is used.
"""

import threading
from collections import deque

TEST_START_STEP = 379
MODEL_TYPES = ("TRANSFER", "CASH_OUT")  # the only types the worker scores
SCHEMA_VERSION = "1.0"


class PaySimError(RuntimeError):
    """Safe-to-show message (missing file, unreadable data)."""


def parse_line(line, row_no):
    """Parse one CSV data line into (tx dict, is_fraud). Raises ValueError on a bad line."""
    f = line.rstrip(b"\r\n").decode("utf-8").split(",")
    if len(f) < 10:
        raise ValueError("unexpected PaySim line")
    tx = {
        "schema_version": SCHEMA_VERSION,
        "tx_id": "paysim-v1:%d" % row_no,
        "step": int(f[0]),
        "nameOrig": f[3],
        "nameDest": f[6],
        "type": f[1],
        "amount": float(f[2]),
        "oldbalanceOrg": float(f[4]),
    }
    return tx, f[9] == "1"


class PaySim:
    def __init__(self, path):
        self.path = path
        self._lock = threading.Lock()
        self._test_offset = None   # byte offset of the first test-section line
        self._test_first = None    # its row number
        self._cursor = {}          # after_row -> (offset, next_row)
        self._windows = {}         # (after_row, count, min_fraud) -> window_after or None

    def available(self):
        try:
            with open(self.path, "rb"):
                return True
        except OSError:
            return False

    def _index(self):
        """Find where the test section starts (one pass over the file, cached)."""
        with self._lock:
            if self._test_offset is not None:
                return
            try:
                with open(self.path, "rb") as fh:
                    fh.readline()  # header
                    offset, row = fh.tell(), 0
                    while True:
                        line = fh.readline()
                        if not line:
                            raise PaySimError("PaySim 테스트 구간(step 379 이상)을 찾지 못했습니다.")
                        row += 1
                        if int(line.split(b",", 1)[0]) >= TEST_START_STEP:
                            self._test_offset, self._test_first = offset, row
                            return
                        offset = fh.tell()
            except OSError:
                raise PaySimError("PaySim 파일을 열 수 없습니다: data/raw/paysim.csv") from None

    @property
    def first_test_row(self):
        self._index()
        return self._test_first

    def _seek_after(self, fh, after_row):
        """Position fh at the first test row whose number is > after_row; return that row number."""
        self._index()
        start_row = max(after_row + 1, self._test_first)
        cached = self._cursor.get(start_row)
        if cached:
            fh.seek(cached[0])
            return cached[1]
        fh.seek(self._test_offset)
        row = self._test_first
        while row < start_row:
            if not fh.readline():
                break
            row += 1
        if len(self._cursor) > 8:
            self._cursor.clear()
        self._cursor[start_row] = (fh.tell(), row)
        return row

    def rows(self, after_row, limit=None):
        """Yield (row_no, tx, is_fraud) for test rows after `after_row`, in file order."""
        try:
            with open(self.path, "rb") as fh:
                row = self._seek_after(fh, after_row)
                n = 0
                for line in fh:
                    if limit is not None and n >= limit:
                        return
                    tx, fraud = parse_line(line, row)
                    yield row, tx, fraud
                    row += 1
                    n += 1
        except OSError:
            raise PaySimError("PaySim 파일을 열 수 없습니다: data/raw/paysim.csv") from None

    def fraud_window_after(self, after_row, count, min_fraud=5, scan_limit=1_000_000):
        """Row number to resume after so the next `count` rows contain >= min_fraud fraud rows.

        Scans forward from `after_row` and returns the earliest such window (starting a few
        rows before its first fraud). Returns None when no such window exists in the scan.
        """
        key = (after_row, count, min_fraud)
        if key in self._windows:
            return self._windows[key]
        lead = min(30, count // 10)
        recent = deque(maxlen=min_fraud)
        first = None
        found = None
        for scanned, (row, tx, is_fraud) in enumerate(self.rows(after_row)):
            if scanned >= scan_limit:
                break
            first = first if first is not None else row
            if is_fraud:
                recent.append(row)
                if len(recent) == min_fraud and recent[-1] - recent[0] < count - lead:
                    found = max(first, recent[0] - lead) - 1
                    break
        if len(self._windows) > 16:
            self._windows.clear()
        self._windows[key] = found
        return found

    def next_model_row(self, after_row, fraud, scan_limit=2_000_000):
        """First TRANSFER/CASH_OUT row after `after_row` with the requested answer."""
        for scanned, (row, tx, is_fraud) in enumerate(self.rows(after_row)):
            if scanned >= scan_limit:
                break
            if tx["type"] in MODEL_TYPES and is_fraud == fraud:
                return row, tx, is_fraud
        return None

    def preview(self, after_row, count, sample=5):
        """Summary of the next `count` rows plus a few example rows with their answers."""
        total = fraud = targets = 0
        first = last = None
        steps = [None, None]
        head, frauds = [], []
        for row, tx, is_fraud in self.rows(after_row, count):
            total += 1
            first = first or row
            last = row
            steps[0] = tx["step"] if steps[0] is None else steps[0]
            steps[1] = tx["step"]
            if tx["type"] in MODEL_TYPES:
                targets += 1
            if is_fraud:
                fraud += 1
            item = {"row": row, "type": tx["type"], "amount": tx["amount"],
                    "nameOrig": tx["nameOrig"], "nameDest": tx["nameDest"],
                    "fraud": is_fraud, "scored": tx["type"] in MODEL_TYPES}
            if len(head) < sample:
                head.append(item)
            if is_fraud and len(frauds) < sample:
                frauds.append(item)
        return {"total": total, "fraud": fraud, "targets": targets, "first_row": first,
                "last_row": last, "step_from": steps[0], "step_to": steps[1],
                "head": head, "frauds": frauds}
