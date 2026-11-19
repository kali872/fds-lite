"""PaySim 원본 거래를 '거래 JSON 규격'으로 바꾸는 코드 + 샘플 파일 만들기

거래 JSON 규격 (Kafka로 보내는 메시지 값)
    {
      "schema_version": "1.0",
      "tx_id": "paysim-v1:<원본 행 번호, 1부터>",
      "step": <정수>,
      "nameOrig": "<보내는 계좌>",
      "nameDest": "<받는 계좌>",
      "type": "<거래 종류>",
      "amount": <숫자>,
      "oldbalanceOrg": <숫자>
    }
    Kafka 메시지 키: nameDest
    순서: step 오름차순, 같은 step 안에서는 원본 행 순서

실행 (저장소 맨 위 폴더에서):
    python services/data/tx_json.py                  # step 379부터 100건
    python services/data/tx_json.py --count 1000     # 1000건
    python services/data/tx_json.py --start-step 1   # 처음부터

출력: data/processed/sample_tx.jsonl  (한 줄에 거래 JSON 하나, JSON Lines 형식)
"""
import argparse
import json
import sys
from pathlib import Path

import pandas as pd

SCHEMA_VERSION = "1.0"
TX_ID_PREFIX = "paysim-v1:"
JSON_FIELDS = ["schema_version", "tx_id", "step", "nameOrig", "nameDest",
               "type", "amount", "oldbalanceOrg"]
RAW_COLUMNS = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "nameDest"]


def load_transactions(path: str, start_step: int = 1) -> pd.DataFrame:
    """원본을 읽고 tx_id(원본 행 번호, 1부터)를 붙인 뒤 전송 순서로 정렬."""
    df = pd.read_csv(path, usecols=RAW_COLUMNS,
                     dtype={"type": "string", "nameOrig": "string", "nameDest": "string"})
    df["row_no"] = range(1, len(df) + 1)          # 필터링·정렬 전에 번호 부여
    df = df[df["step"] >= start_step]
    return df.sort_values(["step", "row_no"], kind="stable")


def to_tx_json(row) -> dict:
    """원본 한 행 -> 거래 JSON(dict)."""
    return {
        "schema_version": SCHEMA_VERSION,
        "tx_id": f"{TX_ID_PREFIX}{int(row.row_no)}",
        "step": int(row.step),
        "nameOrig": str(row.nameOrig),
        "nameDest": str(row.nameDest),
        "type": str(row.type),
        "amount": float(row.amount),
        "oldbalanceOrg": float(row.oldbalanceOrg),
    }


def kafka_key(tx: dict) -> str:
    """Kafka 메시지 키 = 받는 계좌."""
    return tx["nameDest"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/paysim.csv")
    parser.add_argument("--output", default="data/processed/sample_tx.jsonl")
    parser.add_argument("--start-step", type=int, default=379, help="test 구간 시작 step")
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()

    df = load_transactions(args.input, args.start_step).head(args.count)
    if df.empty:
        print(f"선택한 구간에 거래가 0건이라 파일을 만들지 않았습니다. "
              f"--start-step({args.start_step}), --count({args.count}) 값을 확인하세요 "
              f"(PaySim step 범위: 1~743).", file=sys.stderr)
        sys.exit(1)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for row in df.itertuples(index=False):
            f.write(json.dumps(to_tx_json(row), ensure_ascii=False) + "\n")

    types = df["type"].value_counts().to_dict()
    print(f"{out} 저장: {len(df)}건 (step {df['step'].min()}~{df['step'].max()})")
    print(f"거래 종류: {types}")
    print("첫 줄:", out.read_text(encoding="utf-8").splitlines()[0])


if __name__ == "__main__":
    main()
