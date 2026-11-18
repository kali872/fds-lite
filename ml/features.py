
import pandas as pd

FEATURE_COLUMNS = [
    "type",
    "amount",
    "oldbalanceOrg",
    "amount_ratio",
    "dest_prev_count",
]


def prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    """LightGBM 모델 입력 형식을 통일한다."""

    # 필요한 5개 컬럼만 선택
    X = df[FEATURE_COLUMNS].copy()

    # 거래 유형은 범주형으로 처리
    X["type"] = X["type"].astype("category")

    # 나머지 컬럼은 숫자형으로 처리
    numeric_columns = [
        "amount",
        "oldbalanceOrg",
        "amount_ratio",
        "dest_prev_count",
    ]

    for col in numeric_columns:
        X[col] = pd.to_numeric(X[col], errors="raise")

    return X
