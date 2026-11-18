
import numpy as np
import pandas as pd

from lightgbm import LGBMClassifier
from sklearn.metrics import precision_recall_curve

from ml.features import prepare_features


def main():
    train = pd.read_csv("data/processed/train.csv")
    valid = pd.read_csv("data/processed/valid.csv")

    X_train = prepare_features(train)
    y_train = train["isFraud"].astype(int)

    X_valid = prepare_features(valid)
    y_valid = valid["isFraud"].astype(int)

    # F1이 가장 높았던 가중치 1 모델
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

    print("가중치 1 모델의 Recall 목표별 결과")

    for target_recall in [0.90, 0.95, 0.97]:
        valid_indices = np.where(
            recall[:-1] >= target_recall
        )[0]

        if len(valid_indices) == 0:
            print(f"Recall {target_recall:.0%} 달성 불가")
            continue

        best_idx = valid_indices[
            np.argmax(precision[valid_indices])
        ]

        threshold = float(thresholds[best_idx])
        predictions = probabilities >= threshold

        tp = int(((predictions == 1) & (y_valid == 1)).sum())
        fp = int(((predictions == 1) & (y_valid == 0)).sum())
        fn = int(((predictions == 0) & (y_valid == 1)).sum())

        print(f"\n목표 Recall: {target_recall:.0%}")
        print(f"Threshold: {threshold:.8f}")
        print(f"Precision: {precision[best_idx]:.4f}")
        print(f"Recall: {recall[best_idx]:.4f}")
        print(f"TP={tp}, FP={fp}, FN={fn}")


if __name__ == "__main__":
    main()
