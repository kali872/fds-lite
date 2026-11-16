"""PaySim 전처리: 모델 학습용 train / valid / test 파일 만들기

실행 (저장소 맨 위 폴더에서):
    python services/data/preprocess.py
    python services/data/preprocess.py --all-types   # 거래 종류를 거르지 않을 때

입력:  data/raw/paysim.csv
출력:  data/processed/train.csv, valid.csv, test.csv
       data/processed/redis_dest_counts_until_step378.csv (Redis 초기값)
       data/processed/labels_test_from_step379.txt (DB 채점용 정답)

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
    """받는 계좌가 '현재 거래 직전까지' 돈을 받은 횟수.

    순서: step 오름차순, 같은 step 안에서는 원본 행 순서(tx_id) 그대로.
    현재 거래는 세지 않고, 바로 앞 거래까지 셉니다. (같은 step 안의 앞 거래 포함)
    실시간 처리(Redis)도 같은 순서로 '조회 -> 판정 -> +1' 하면 값이 같아집니다.
    가맹점 결제 등 모든 거래 종류를 다 센 뒤에 거래 종류를 거릅니다.
    """
    df = df.sort_values(["step", "tx_id"], kind="stable")
    df["dest_prev_count"] = df.groupby("nameDest").cumcount()
    return df


def save_redis_init_counts(df: pd.DataFrame, out_dir: Path) -> None:
    """test 구간만 재생할 때 Redis에 미리 넣을 값.

    valid 구간 끝(step VALID_END_STEP)까지 받는 계좌별로 받은 횟수를 셉니다.
    모든 거래 종류를 셉니다.
    """
    init = (df.loc[df["step"] <= VALID_END_STEP, "nameDest"]
              .value_counts().rename_axis("nameDest").reset_index(name="count"))
    path = out_dir / f"redis_dest_counts_until_step{VALID_END_STEP}.csv"
    init.to_csv(path, index=False)
    print(f"  {path.name}: 받는 계좌 {len(init):,}개 (Redis 초기값)")


def save_db_labels(df: pd.DataFrame, out_dir: Path) -> None:
    """DB 채점용 정답 파일 (test 구간, 모든 거래 종류).

    형식: 공백으로 구분한 텍스트, 첫 줄은 컬럼 이름
        tx_id isFraud isFlaggedFraud
        paysim-v1:5444005 false false
    tx_id는 거래 JSON 규격과 같은 'paysim-v1:<원본 행 번호>' 형식입니다.
    """
    part = df.loc[df["step"] > VALID_END_STEP].sort_values("tx_id")
    labels = pd.DataFrame({
        "tx_id": "paysim-v1:" + part["tx_id"].astype(str),
        "isFraud": np.where(part["isFraud"] == 1, "true", "false"),
        "isFlaggedFraud": np.where(part["isFlaggedFraud"] == 1, "true", "false"),
    })
    path = out_dir / f"labels_test_from_step{VALID_END_STEP + 1}.txt"
    labels.to_csv(path, sep=" ", index=False)
    print(f"  {path.name}: 거래 {len(labels):,}건, 사기 {int(part['isFraud'].sum()):,}건 (DB 정답)")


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

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    save_redis_init_counts(df, out_dir)
    save_db_labels(df, out_dir)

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
