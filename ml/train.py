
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

    # 1. 학습 및 검증 데이터 불러오기
    print("1. 데이터 불러오는 중...")

    train_df = pd.read_csv(data_dir / "train.csv")
    valid_df = pd.read_csv(data_dir / "valid.csv")

    # 2. 데이터 검증
    if train_df.empty or valid_df.empty:
        raise ValueError("학습 또는 검증 데이터가 비어 있습니다.")

    if train_df["step"].max() >= valid_df["step"].min():
        raise ValueError(
            "학습과 검증 데이터의 시간 구간이 겹칩니다."
        )

    # 3. 입력 특징(X)과 정답(y) 분리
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

    # 4. 클래스 불균형 확인
    fraud_count = int((y_train == 1).sum())
    normal_count = int((y_train == 0).sum())

    data_weight_ratio = normal_count / fraud_count

    print(f"정상 거래: {normal_count:,}건")
    print(f"사기 거래: {fraud_count:,}건")
    print(f"데이터 기준 가중치 비율: {data_weight_ratio:.2f}")

    # 5. 최종 LightGBM 모델 생성
    # 실험 결과에 따라 가중치 1 적용
    model = LGBMClassifier(
        n_estimators=100,
        learning_rate=0.05,
        num_leaves=31,
        scale_pos_weight=1,
        random_state=42,
        verbosity=-1,
        n_jobs=-1,
    )

    # model 생성 후 실제 가중치 확인
    print(
        f"실제 모델 가중치: "
        f"{model.get_params()['scale_pos_weight']}"
    )

    # 6. LightGBM 학습
    print("\n2. LightGBM 학습 시작...")

    model.fit(
        X_train,
        y_train,
        categorical_feature=["type"],
    )

    print("모델 학습 완료!")

    # 7. 검증 데이터 예측
    print("\n3. 검증 데이터 평가 중...")

    valid_probs = model.predict_proba(X_valid)[:, 1]

    # 8. Recall 95% 이상을 만족하면서
    # Precision이 가장 높은 임계값 선택
    target_recall = 0.95

    precision, recall, thresholds = precision_recall_curve(
        y_valid,
        valid_probs,
    )

    valid_indices = np.where(
        recall[:-1] >= target_recall
    )[0]

    if len(valid_indices) == 0:
        raise ValueError(
            "목표 Recall을 달성하는 임계값이 없습니다."
        )

    best_idx = valid_indices[
        np.argmax(precision[valid_indices])
    ]

    best_threshold = float(thresholds[best_idx])

    # 9. 선택된 임계값으로 거래 분류
    valid_predictions = (
        valid_probs >= best_threshold
    ).astype(int)

    print(f"선택된 임계값: {best_threshold:.8f}")

    # 10. 검증 성능 출력
    print("\n검증 데이터 성능:")

    print(
        classification_report(
            y_valid,
            valid_predictions,
            zero_division=0,
        )
    )

    print("혼동 행렬:")
    print(
        confusion_matrix(
            y_valid,
            valid_predictions,
            labels=[0, 1],
        )
    )

    valid_ap = average_precision_score(
        y_valid,
        valid_probs,
    )

    print(
        f"Validation Average Precision: {valid_ap:.4f}"
    )

    # 11. 최종 모델 및 임계값 저장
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
