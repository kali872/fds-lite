import joblib
from pathlib import Path

import pandas as pd
from lightgbm import LGBMClassifier
from sklearn.metrics import (
    classification_report,
    average_precision_score,
    precision_recall_curve,
)

from ml.features import prepare_features


def train_model(csv_path):
    # 1. A파트 전처리 데이터 불러오기
    df = pd.read_csv(csv_path)

    # 2. step 기준 시간순 정렬
    if "step" not in df.columns:
        raise ValueError("시간순 분리를 위해 step 컬럼이 필요합니다.")

    df = df.sort_values("step").reset_index(drop=True)

    # 3. 학습 특징과 정답 분리
    X = prepare_features(df)
    y = df["isFraud"].astype(int)

    # 4. step 단위로 학습/검증/평가 분리
    steps = sorted(df["step"].unique())
    if len(steps) < 3:
        raise ValueError("서로 다른 step이 최소 3개 필요합니다.")

    train_end = steps[int(len(steps) * 0.7)]
    valid_end = steps[int(len(steps) * 0.85)]

    train_mask = df["step"] < train_end
    valid_mask = (df["step"] >= train_end) & (df["step"] < valid_end)
    test_mask = df["step"] >= valid_end

    X_train, y_train = X[train_mask], y[train_mask]
    X_valid, y_valid = X[valid_mask], y[valid_mask]
    X_test, y_test = X[test_mask], y[test_mask]

    # 5. 사기 거래 가중치 계산
    fraud_count = (y_train == 1).sum()
    normal_count = (y_train == 0).sum()

    if fraud_count == 0:
        raise ValueError("학습 데이터에 사기 거래가 없습니다.")

    scale_pos_weight = normal_count / fraud_count

    # 6. LightGBM 모델 생성
    model = LGBMClassifier(
        n_estimators=100,
        learning_rate=0.05,
        num_leaves=31,
        scale_pos_weight=scale_pos_weight,
        random_state=42,
        verbosity=-1,
    )

    # 7. 모델 학습
    model.fit(X_train, y_train)

    # 8. 검증 데이터에서 판정 임계값 선택
    valid_probs = model.predict_proba(X_valid)[:, 1]

    precision, recall, thresholds = precision_recall_curve(y_valid, valid_probs)

    f1_scores = (
        2 * precision[:-1] * recall[:-1] / (precision[:-1] + recall[:-1] + 1e-10)
    )

    best_idx = f1_scores.argmax()
    best_threshold = float(thresholds[best_idx])

    print(f"선택된 임계값: {best_threshold:.4f}")

    # 9. 평가 데이터로 최종 성능 확인
    test_probs = model.predict_proba(X_test)[:, 1]
    predictions = (test_probs >= best_threshold).astype(int)

    print("\n최종 평가 결과")
    print(classification_report(y_test, predictions, zero_division=0))

    print("Average Precision:", average_precision_score(y_test, test_probs))


    # 10. 학습된 모델과 임계값 저장
    model_dir = Path("ml/models")
    model_dir.mkdir(parents=True, exist_ok=True)

    joblib.dump(
        {
            "model": model,
            "threshold": best_threshold,
        },
        model_dir / "fraud_model.joblib",
    )

    print("모델 저장 완료!")

    return model, best_threshold


if __name__ == "__main__":
    train_model("data/paysim.csv")
