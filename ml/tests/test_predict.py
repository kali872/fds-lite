
import numpy as np
import joblib

from ml.predict import FraudPredictor


class FakeModel:
    def predict_proba(self, X):
        # 테스트용: 사기 위험 점수를 0.8로 고정
        return np.array([[0.2, 0.8]])


def test_predict_suspicious(tmp_path):
    # 임시 모델 파일 생성
    model_path = tmp_path / "test_model.joblib"

    joblib.dump(
        {
            "model": FakeModel(),
            "threshold": 0.5,
        },
        model_path,
    )

    # A파트 최종 모델 입력 규격
    transaction = {
        "tx_id": "paysim-v1:3",
        "type": "TRANSFER",
        "amount": 181.0,
        "oldbalanceOrg": 181.0,
        "amount_ratio": 1.0,
        "dest_prev_count": 0,
    }

    # 예측 객체 생성
    predictor = FraudPredictor(model_path)

    # 예측 실행
    result = predictor.predict(transaction)

    # 결과 확인
    assert result["is_suspicious"] is True
    assert result["risk_score"] == 0.8


def test_predict_null_amount_ratio(tmp_path):
    # 임시 모델 파일 생성
    model_path = tmp_path / "test_model.joblib"

    joblib.dump(
        {
            "model": FakeModel(),
            "threshold": 0.5,
        },
        model_path,
    )

    # amount_ratio가 null인 거래
    transaction = {
        "tx_id": "paysim-v1:4",
        "type": "CASH_OUT",
        "amount": 500000.0,
        "oldbalanceOrg": 0.0,
        "amount_ratio": None,
        "dest_prev_count": 2,
    }

    predictor = FraudPredictor(model_path)
    result = predictor.predict(transaction)

    assert result["is_suspicious"] is True
    assert result["risk_score"] == 0.8
