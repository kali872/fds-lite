
import numpy as np
import pandas as pd

from lightgbm import LGBMClassifier
from sklearn.metrics import (
    precision_recall_curve,
    average_precision_score,
    confusion_matrix,
)

from ml.features import prepare_features


def evaluate_model(X_train, y_train, X_valid, y_valid, name):
    model = LGBMClassifier(
        n_estimators=100,
        learning_rate=0.05,
        num_leaves=31,
        scale_pos_weight=1,
        random_state=42,
        verbosity=-1,
        n_jobs=-1,
    )

    model.fit(
        X_train,
        y_train,
        categorical_feature=["type"],
    )

    probabilities = model.predict_proba(X_valid)[:, 1]

    precision, recall, thresholds = precision_recall_curve(
        y_valid, probabilities
    )

    # 검증 데이터에서 F1 최대 임계값 선택
    f1_scores = (
        2 * precision[:-1] * recall[:-1]
        / (precision[:-1] + recall[:-1] + 1e-10)
    )
    
    best_idx = int(np.argmax(f1_scores))
    threshold = float(thresholds[best_idx])

    predictions = (probabilities >= threshold).astype(int)

    tn, fp, fn, tp = confusion_matrix(
        y_valid, predictions, labels=[0, 1]
    ).ravel()

    p = tp / (tp + fp) if tp + fp else 0
    r = tp / (tp + fn) if tp + fn else 0
    f1 = 2 * p * r / (p + r) if p + r else 0

    ap = average_precision_score(y_valid, probabilities)

    return {
        "model": name,
        "threshold": threshold,
        "precision": p,
        "recall": r,
        "f1": f1,
        "AP": ap,
        "FP": int(fp),
        "FN": int(fn),
        "TP": int(tp),
    }


def main():
    print("데이터 불러오는 중...")

    train = pd.read_csv("data/processed/train.csv")
    valid = pd.read_csv("data/processed/valid.csv")

    X_train = prepare_features(train)
    X_valid = prepare_features(valid)

    y_train = train["isFraud"].astype(int)
    y_valid = valid["isFraud"].astype(int)

    results = []

    # 모델 A: 전체 5개 특징
    print("\n모델 A: 전체 5개 특징 학습 중...")
    results.append(
        evaluate_model(
            X_train, y_train,
            X_valid, y_valid,
            "5_features",
        )
    )

    # 모델 B: dest_prev_count 제거
    print("\n모델 B: dest_prev_count 제거 후 학습 중...")

    X_train_reduced = X_train.drop(columns=["dest_prev_count"])
    X_valid_reduced = X_valid.drop(columns=["dest_prev_count"])

    results.append(
        evaluate_model(
            X_train_reduced, y_train,
            X_valid_reduced, y_valid,
            "without_dest_prev_count",
        )
    )

    results_df = pd.DataFrame(results)

    print("\n========== 특징 제거 실험 결과 ==========")
    print(
        results_df.to_string(
            index=False,
            float_format=lambda x: f"{x:.8f}",
        )
    )

    results_df.to_csv(
        "ml/ablation_results.csv",
        index=False,
    )

    print("\n결과 저장 완료: ml/ablation_results.csv")


if __name__ == "__main__":
    main()
