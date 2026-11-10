
from pathlib import Path

import joblib
import pandas as pd

from ml.features import prepare_features


class FraudPredictor:
    def __init__(self, model_path="ml/models/fraud_model.joblib"):
        # 학습된 모델 파일 경로
        model_file = Path(model_path)

        if not model_file.exists():
            raise FileNotFoundError(
                f"학습된 모델 파일이 없습니다: {model_file}"
            )

        # 모델과 임계값 불러오기
        saved = joblib.load(model_file)

        self.model = saved["model"]
        self.threshold = saved["threshold"]

    def predict(self, transaction):
        # 거래 데이터 1건을 DataFrame으로 변환
        df = pd.DataFrame([transaction])

        # 학습 때와 동일한 입력 특징 생성
        X = prepare_features(df)

        # 사기 위험 점수 예측
        score = float(self.model.predict_proba(X)[0, 1])

        # 임계값을 기준으로 의심 거래 판정
        return {
            "is_suspicious": score >= self.threshold,
            "risk_score": score,
        }
