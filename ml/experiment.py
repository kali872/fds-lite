
import numpy as np
import pandas as pd

from lightgbm import LGBMClassifier
from sklearn.metrics import (
    precision_recall_curve,
    average_precision_score,
    confusion_matrix,
)

from ml.features import prepare_features


def find_best_threshold(y_true, probabilities):
    precision, recall, thresholds = precision_recall_curve(
        y_true, probabilities
    )

    f1_scores = (
        2 * precision[:-1] * recall[:-1]
        / (precision[:-1] + recall[:-1] + 1e-10)
    )

    best_idx = int(np.argmax(f1_scores))

    return float(thresholds[best_idx])


def run_experiments():
    print("데이터 불러오는 중...")

    train_df = pd.read_csv("data/processed/train.csv")
    valid_df = pd.read_csv("data/processed/valid.csv")

    X_train = prepare_features(train_df)
    y_train = train_df["isFraud"].astype(int)

    X_valid = prepare_features(valid_df)
    y_valid = valid_df["isFraud"].astype(int)

    normal_count = int((y_train == 0).sum())
    fraud_count = int((y_train == 1).sum())

    original_weight = normal_count / fraud_count

    weights = [1, 10, 50, 100, original_weight]

    results = []

    for weight in weights:
        print(f"\n가중치 {weight:.2f} 학습 중...")

        model = LGBMClassifier(
            n_estimators=100,
            learning_rate=0.05,
            num_leaves=31,
            scale_pos_weight=weight,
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

        threshold = find_best_threshold(
            y_valid, probabilities
        )

        predictions = (
            probabilities >= threshold
        ).astype(int)

        tn, fp, fn, tp = confusion_matrix(
            y_valid, predictions, labels=[0, 1]
        ).ravel()

        precision = tp / (tp + fp) if tp + fp else 0
        recall = tp / (tp + fn) if tp + fn else 0

        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall else 0
        )

        ap = average_precision_score(
            y_valid, probabilities
        )

        results.append({
            "weight": weight,
            "threshold": threshold,
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "average_precision": ap,
            "FP": int(fp),
            "FN": int(fn),
            "TP": int(tp),
        })

        print(
            f"Precision={precision:.4f}, "
            f"Recall={recall:.4f}, "
            f"F1={f1:.4f}, "
            f"AP={ap:.4f}, "
            f"FP={fp}"
        )

    results_df = pd.DataFrame(results)

    print("\n========== 최종 비교 ==========")
    print(
        results_df.to_string(
            index=False,
            float_format=lambda x: f"{x:.4f}",
        )
    )

    # 검증 F1이 가장 높은 모델 설정
    best = results_df.loc[results_df["f1"].idxmax()]

    print("\n검증 F1 기준 최적 가중치:")
    print(best.to_string())

    # 실험 결과 저장 (모델 파일은 덮어쓰지 않음)
    results_df.to_csv(
        "ml/experiment_results.csv",
        index=False,
    )

    print("\n실험 결과 저장: ml/experiment_results.csv")


if __name__ == "__main__":
    run_experiments()
