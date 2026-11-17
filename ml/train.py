
import joblib
import numpy as np
import pandas as pd

from pathlib import Path
from lightgbm import LGBMClassifier
from sklearn.metrics import (
    classification_report,
    average_precision_score,
    precision_recall_curve,
    confusion_matrix,
)

from ml.features import prepare_features


def train_model(data_dir="data/processed"):
    data_dir = Path(data_dir)

    # 1. 데이터 불러오기
    print("1. 데이터 불러오는 중...")

    train_df = pd.read_csv(data_dir / "train.csv")
    valid_df = pd.read_csv(data_dir / "valid.csv")

    # 2. 데이터 검증
    if train_df.empty or valid_df.empty:
        raise ValueError("학습 또는 검증 데이터가 비어 있습니다.")

    if train_df["step"].max() >= valid_df["step"].min():
        raise ValueError("학습과 검증 데이터의 시간 구간이 겹칩니다.")

    # 3. 모델 입력 X / 정답 y 분리
    X_train = prepare_features(train_df)
    y_train = train_df["isFraud"].astype(int)

    X_valid = prepare_features(valid_df)
    y_valid = valid_df["isFraud"].astype(int)

    if y_train.nunique() != 2 or y_valid.nunique() != 2:
        raise ValueError(
            "학습/검증 데이터에 정상과 사기 거래가 모두 필요합니다."
        )

    print(f"학습 데이터: {len(X_train):,}건")
    print(f"검증 데이터: {len(X_valid):,}건")

    # 4. 클래스 불균형 처리
    fraud_count = int((y_train == 1).sum())
    normal_count = int((y_train == 0).sum())

    scale_pos_weight = normal_count / fraud_count

    print(f"정상 거래: {normal_count:,}건")
    print(f"사기 거래: {fraud_count:,}건")
    print(f"사기 가중치: {scale_pos_weight:.2f}")

    # 5. 모델 생성
    model = LGBMClassifier(
        n_estimators=100,
        learning_rate=0.05,
        num_leaves=31,
        scale_pos_weight=scale_pos_weight,
        random_state=42,
        verbosity=-1,
        n_jobs=-1,
    )

    # 6. 학습 시작
    print("\n2. LightGBM 학습 시작...")

    model.fit(
        X_train,
        y_train,
        categorical_feature=["type"],
    )

    print("모델 학습 완료!")

    # 7. 검증 데이터로 예측
    print("\n3. 검증 데이터 평가 중...")

    valid_probs = model.predict_proba(X_valid)[:, 1]

    # 8. 검증 데이터에서 F1 최대 임계값 선택
    precision, recall, thresholds = precision_recall_curve(
        y_valid,
        valid_probs,
    )

    f1_scores = (
        2 * precision[:-1] * recall[:-1]
        / (precision[:-1] + recall[:-1] + 1e-10)
    )

    best_idx = int(np.argmax(f1_scores))
    best_threshold = float(thresholds[best_idx])

    valid_predictions = (
        valid_probs >= best_threshold
    ).astype(int)

    print(f"선택된 임계값: {best_threshold:.4f}")

    # 9. 검증 성능 출력
    print("\n검증 데이터 성능:")
    print(
        classification_report(
            y_valid,
            valid_predictions,
            zero_division=0,
        )
    )

    print("혼동 행렬:")
    print(confusion_matrix(y_valid, valid_predictions))

    valid_ap = average_precision_score(
        y_valid,
        valid_probs,
    )
    print(f"Validation Average Precision: {valid_ap:.4f}")

    # 10. 모델 저장
    model_dir = Path("ml/models")
    model_dir.mkdir(parents=True, exist_ok=True)

    model_path = model_dir / "fraud_model.joblib"

    joblib.dump(
        {
            "model": model,
            "threshold": best_threshold,
        },
        model_path,
    )

    print(f"\n모델 저장 완료: {model_path}")

    return model, best_threshold


if __name__ == "__main__":
    train_model()
