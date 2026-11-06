import argparse
import hashlib
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, confusion_matrix, precision_recall_curve

from .contracts import TYPES, from_csv
from .features import FEATURES, FEATURE_VERSION, HISTORY_LIMIT, STEP_WINDOW, feature_values, next_history


def run(csv_path, output, rows=500000, synthetic=False):
    required = ['step', 'type', 'amount', 'nameOrig', 'nameDest', 'oldbalanceOrg', 'isFraud']
    frame = pd.read_csv(csv_path, nrows=rows, dtype=str, usecols=required)
    if not set(required) <= set(frame.columns) or frame[required].isna().any().any():
        raise ValueError('CSV columns or missing values do not match the contract')
    steps = frame['step'].astype(int)
    if not steps.is_monotonic_increasing:
        raise ValueError('CSV must be in non-decreasing step order; retain stable original row IDs')
    y = frame['isFraud'].astype(int)
    if not y.isin([0, 1]).all():
        raise ValueError('isFraud must be binary')
    history, values = defaultdict(list), []
    for i, row in enumerate(frame.to_dict('records'), 1):
        tx = from_csv(row, 'training', i)
        old = history[tx.sender_account_id]
        values.append(feature_values(tx, old))
        history[tx.sender_account_id] = next_history(tx, old)
    x = pd.DataFrame(values, columns=FEATURES)
    unique_steps = sorted(steps.unique())
    if len(unique_steps) < 5:
        raise ValueError('Need at least five steps; use more data')
    b1, b2 = unique_steps[int(len(unique_steps)*.6)], unique_steps[int(len(unique_steps)*.8)]
    masks = {'train': steps < b1, 'validation': (steps >= b1) & (steps < b2), 'test': steps >= b2}
    stats = {}
    for name, mask in masks.items():
        if y[mask].nunique() != 2:
            raise ValueError(f'{name} needs both classes; include more source data')
        stats[name] = dict(rows=int(mask.sum()), fraud=int(y[mask].sum()),
                           step_min=int(steps[mask].min()), step_max=int(steps[mask].max()))
    model = lgb.LGBMClassifier(objective='binary', metric='average_precision',
        n_estimators=200, num_leaves=15, learning_rate=.05, n_jobs=2,
        random_state=42, deterministic=True, force_col_wise=True, verbosity=-1)
    model.fit(x[masks['train']], y[masks['train']], categorical_feature=['type_code'],
        eval_set=[(x[masks['validation']], y[masks['validation']])],
        callbacks=[lgb.early_stopping(20, first_metric_only=True, verbose=False)])
    vp = model.predict_proba(x[masks['validation']])[:, 1]
    precision, recall, thresholds = precision_recall_curve(y[masks['validation']], vp)
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(precision[:-1] + recall[:-1], 1e-15)
    threshold = float(thresholds[np.argmax(f1)])
    pred = model.predict_proba(x[masks['test']])[:, 1]
    tn, fp, fn, tp = map(int, confusion_matrix(y[masks['test']], pred >= threshold, labels=[0, 1]).ravel())
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    model_path = output / 'model.txt'
    model.booster_.save_model(str(model_path))
    reloaded = lgb.Booster(model_file=str(model_path))
    np.testing.assert_allclose(reloaded.predict(x[masks['test']].head(10), num_threads=1), pred[:10])
    source_hash = hashlib.sha256()
    with Path(csv_path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024*1024), b''):
            source_hash.update(chunk)
    metadata = dict(model_version='lgbm-' + hashlib.sha256(model_path.read_bytes()).hexdigest()[:12],
        model_sha256=hashlib.sha256(model_path.read_bytes()).hexdigest(), feature_version=FEATURE_VERSION,
        features=FEATURES, type_categories=TYPES, history_limit=HISTORY_LIMIT, step_window=STEP_WINDOW,
        threshold=threshold, threshold_selection='validation F1 maximum; test not tuned',
        synthetic_demo_only=synthetic, source_file=Path(csv_path).name, source_sha256=source_hash.hexdigest(),
        sampling='first N rows; chronological step split; prior-only history', splits=stats,
        created_at=datetime.now(timezone.utc).isoformat(), lightgbm_version=lgb.__version__,
        test_metrics=dict(precision=tp/max(tp+fp, 1), recall=tp/max(tp+fn, 1),
            average_precision=float(average_precision_score(y[masks['test']], pred)),
            true_positive=tp, false_positive=fp, false_negative=fn, true_negative=tn),
        model_reload_verified=True)
    (output/'metadata.json').write_text(json.dumps(metadata, indent=2), encoding='utf-8')
    print(json.dumps(metadata, indent=2), flush=True)


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('csv')
    p.add_argument('--output', default='/models/current')
    p.add_argument('--rows', type=int, default=500000)
    p.add_argument('--synthetic-demo', action='store_true')
    a = p.parse_args()
    run(a.csv, a.output, a.rows, a.synthetic_demo)
