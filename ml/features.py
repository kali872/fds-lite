
import pandas as pd

FEATURE_COLUMNS = [
    "type",
    "amount",
    "oldbalanceOrg",
    "amount_ratio",
    "orig_tx_count",
    "orig_avg_amount",
]


def prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    """LightGBM 모델 입력 형식을 통일한다."""

    # 필요한 6개 컬럼만 선택
    X = df[FEATURE_COLUMNS].copy()

    # 거래 유형을 범주형으로 변환
    X["type"] = X["type"].astype("category")

    # 나머지는 숫자형으로 변환
    numeric_columns = [
        "amount",
        "oldbalanceOrg",
        "amount_ratio",
        "orig_tx_count",
        "orig_avg_amount",
    ]

    for col in numeric_columns:
        X[col] = pd.to_numeric(X[col], errors="raise")

    return X
