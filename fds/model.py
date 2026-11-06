import hashlib
import json
from pathlib import Path

import lightgbm as lgb
import pandas as pd

from .contracts import TYPES
from .features import FEATURES, FEATURE_VERSION, HISTORY_LIMIT, STEP_WINDOW


class Detector:
    def __init__(self, directory):
        directory = Path(directory)
        self.metadata = json.loads((directory / 'metadata.json').read_text())
        if self.metadata['feature_version'] != FEATURE_VERSION or self.metadata['features'] != FEATURES:
            raise ValueError('Model feature contract mismatch')
        if self.metadata['history_limit'] != HISTORY_LIMIT or self.metadata['step_window'] != STEP_WINDOW:
            raise ValueError('Model history configuration mismatch')
        if self.metadata['type_categories'] != TYPES:
            raise ValueError('Model transaction-type mapping mismatch')
        path = directory / 'model.txt'
        if hashlib.sha256(path.read_bytes()).hexdigest() != self.metadata['model_sha256']:
            raise ValueError('Model artifact checksum mismatch')
        self.model = lgb.Booster(model_file=str(path))
        self.threshold = float(self.metadata['threshold'])
        if not 0 <= self.threshold <= 1:
            raise ValueError('Invalid model threshold')

    def score(self, values):
        frame = pd.DataFrame([values], columns=FEATURES)
        return float(self.model.predict(frame, num_threads=1)[0])
