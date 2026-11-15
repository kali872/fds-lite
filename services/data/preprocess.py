"""PaySim 전처리: 모델 학습용 train / valid / test 파일 만들기

실행 (저장소 맨 위 폴더에서):
    python services/data/preprocess.py
    python services/data/preprocess.py --all-types   # 거래 종류를 거르지 않을 때

입력:  data/raw/paysim.csv
출력:  data/processed/train.csv, valid.csv, test.csv

하는 일
  1. 정답 힌트가 되는 컬럼은 읽지 않음
     (newbalanceOrig, oldbalanceDest, newbalanceDest)
  2. tx_id (거래 번호), amount_ratio, dest_prev_count 만들기
  3. 사기가 있는 TRANSFER, CASH_OUT 거래만 남기기 (기본값)
  4. step(시간) 순서로 train / valid / test 나누기
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

# 데이터 탐색 결과로 정한 나누는 지점 (거래 수 기준 약 70% / 15% / 15%)
TRAIN_END_STEP = 323   # 1 ~ 323   -> train
VALID_END_STEP = 378   # 324 ~ 378 -> valid, 379 ~ -> test

# 사기가 발생하는 거래 종류
FRAUD_TYPES = ["TRANSFER", "CASH_OUT"]

OUTPUT_COLUMNS = [
    "tx_id", "step",                                   # 식별, 데이터 나누기용 (모델 입력 X)
    "type", "amount", "oldbalanceOrg",                 # 모델 입력
    "amount_ratio", "dest_prev_count",                 # 모델 입력 (새로 만든 컬럼)
    "isFraud",                                         # 정답
    "isFlaggedFraud",                                  # 비교용 (모델 입력 X)
]


def add_dest_prev_count(df: pd.DataFrame) -> pd.DataFrame:
    """받는 계좌가 '이전 step까지' 돈을 받은 횟수.

    같은 step 안의 거래 순서는 실제 시간 순서가 아닐 수 있어서
    같은 step의 거래는 세지 않습니다. 실시간 처리(Redis)도 같은 규칙을 써야 해요.
    가맹점 결제 등 모든 거래 종류를 다 세고 난 뒤에 거래 종류를 거릅니다.
    """
    per = (df.groupby(["nameDest", "step"]).size().rename("n").reset_index()
             .sort_values(["nameDest", "step"]))
    per["dest_prev_count"] = per.groupby("nameDest")["n"].cumsum() - per["n"]
    return df.merge(per[["nameDest", "step", "dest_prev_count"]],
                    on=["nameDest", "step"], how="left")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/paysim.csv")
    parser.add_argument("--output-dir", default="data/processed")
    parser.add_argument("--all-types", action="store_true",
                        help="TRANSFER, CASH_OUT 외의 거래도 남기기")
    args = parser.parse_args()

    print("1/4 원본 읽는 중...")
    use_cols = ["step", "type", "amount", "oldbalanceOrg", "nameDest",
                "isFraud", "isFlaggedFraud"]
    df = pd.read_csv(args.input, usecols=use_cols,
                     dtype={"type": "category", "nameDest": "string"})
    df.insert(0, "tx_id", np.arange(1, len(df) + 1))   # 원본 순서대로 1부터 번호

    print("2/4 새 컬럼 만드는 중...")
    # 잔액이 0이면 비율을 계산할 수 없어서 빈 값으로 둠 (LightGBM은 빈 값을 처리할 수 있음)
    df["amount_ratio"] = np.where(df["oldbalanceOrg"] > 0,
                                  df["amount"] / df["oldbalanceOrg"], np.nan)
    df = add_dest_prev_count(df)

    if not args.all_types:
        df = df[df["type"].isin(FRAUD_TYPES)]
        df["type"] = df["type"].cat.remove_unused_categories()

    df = df.sort_values("tx_id")[OUTPUT_COLUMNS]

    print("3/4 train / valid / test 나누는 중...")
    splits = {
        "train": df[df["step"] <= TRAIN_END_STEP],
        "valid": df[(df["step"] > TRAIN_END_STEP) & (df["step"] <= VALID_END_STEP)],
        "test": df[df["step"] > VALID_END_STEP],
    }

    print("4/4 저장하는 중...")
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    total = len(df)
    for name, part in splits.items():
        part.to_csv(out_dir / f"{name}.csv", index=False)
        frauds = int(part["isFraud"].sum())
        print(f"  {name}.csv: 거래 {len(part):,}건 ({len(part) / total:.1%}), "
              f"사기 {frauds:,}건 ({frauds / max(len(part), 1):.3%}), "
              f"step {part['step'].min()}~{part['step'].max()}")

    print(f"\n완료! 저장 위치: {out_dir.resolve()}")


if __name__ == "__main__":
    main()
