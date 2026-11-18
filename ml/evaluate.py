
import joblib
import pandas as pd

from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    average_precision_score,
    precision_score,
    recall_score,
    f1_score,
)

from ml.features import prepare_features


def evaluate():
    # 1. 최종 모델 불러오기
    saved = joblib.load("ml/models/fraud_model.joblib")

    model = saved["model"]
    threshold = saved["threshold"]

    print(f"최종 판정 임계값: {threshold:.8f}")

    # 2. test 데이터 불러오기
    test_df = pd.read_csv("data/processed/test.csv")

    X_test = prepare_features(test_df)
    y_test = test_df["isFraud"].astype(int)

    # 3. 모델 예측
    probabilities = model.predict_proba(X_test)[:, 1]
    predictions = (probabilities >= threshold).astype(int)

    # 4. 평가 지표 계산
    print("\n========== 최종 TEST 평가 ==========")

    print(
        classification_report(
            y_test,
            predictions,
            zero_division=0,
        )
    )

    print("혼동 행렬:")
    print(confusion_matrix(y_test, predictions, labels=[0, 1]))

    print(f"Precision: {precision_score(y_test, predictions, zero_division=0):.4f}")
    print(f"Recall: {recall_score(y_test, predictions, zero_division=0):.4f}")
    print(f"F1-score: {f1_score(y_test, predictions, zero_division=0):.4f}")

    ap = average_precision_score(y_test, probabilities)
    print(f"Average Precision: {ap:.4f}")


if __name__ == "__main__":
    evaluate()
