"""받는 계좌(nameDest) 기록이 사기 탐지에 쓸모 있는지 확인

실행 (저장소 맨 위 폴더에서):
    python services/data/explore_dest.py data/raw/PS_20174392719_1491204439457_log.csv

확인하는 것
  1. 받는 계좌가 몇 번씩 나오는지
  2. 받는 계좌 종류 (C: 개인, M: 가맹점)별 사기 건수
  3. "이 받는 계좌가 이전 시간대(step)에 돈을 몇 번 받았나"에 따라 사기 비율이 달라지는지
     -> 많이 달라지면 모델 입력으로 쓸 만하고, Redis가 이 기록을 맡을 수 있어요.

주의: 같은 step 안의 거래 순서는 실제 시간 순서가 아닐 수 있어서,
      '이전 step까지'의 기록만 세요. (같은 step의 거래는 세지 않음)
"""
import sys

import pandas as pd

path = sys.argv[1] if len(sys.argv) > 1 else "data/raw/paysim.csv"
df = pd.read_csv(path, usecols=["step", "type", "nameDest", "isFraud"],
                 dtype={"type": "category", "nameDest": "string"})


def line(title):
    print("\n" + "=" * 10 + f" {title} " + "=" * 10)


line("1. 받는 계좌(nameDest) 등장 횟수")
counts = df["nameDest"].value_counts()
print(f"서로 다른 받는 계좌 수: {len(counts):,}개 (거래 {len(df):,}건)")
print(f"한 번만 나온 계좌: {int((counts == 1).sum()):,}개 ({(counts == 1).mean():.2%})")
print(f"두 번 이상 나온 계좌: {int((counts > 1).sum()):,}개")
print(f"가장 많이 나온 계좌의 등장 횟수: {int(counts.max())}번")

line("2. 받는 계좌 종류별 사기 건수")
df["dest_kind"] = df["nameDest"].str[0]
by_kind = df.groupby("dest_kind").agg(trades=("isFraud", "size"), frauds=("isFraud", "sum"))
print(by_kind.to_string())

line("3. 이전 step까지 받은 횟수별 사기 비율 (TRANSFER, CASH_OUT만)")
# 받는 계좌별, step별 받은 건수 -> 이전 step까지 누적
per = (df.groupby(["nameDest", "step"]).size().rename("n").reset_index()
         .sort_values(["nameDest", "step"]))
per["dest_prev_count"] = per.groupby("nameDest")["n"].cumsum() - per["n"]
df = df.merge(per[["nameDest", "step", "dest_prev_count"]], on=["nameDest", "step"], how="left")

target = df[df["type"].isin(["TRANSFER", "CASH_OUT"])].copy()
bins = [-1, 0, 4, 19, 49, float("inf")]
labels = ["0번", "1~4번", "5~19번", "20~49번", "50번 이상"]
target["bucket"] = pd.cut(target["dest_prev_count"], bins=bins, labels=labels)
table = target.groupby("bucket", observed=False).agg(trades=("isFraud", "size"),
                                                     frauds=("isFraud", "sum"))
table["fraud_rate"] = (table["frauds"] / table["trades"]).map("{:.4%}".format)
print(table.to_string())

fraud = target["isFraud"] == 1
print(f"\n사기 거래의 이전 받은 횟수 중앙값: {target.loc[fraud, 'dest_prev_count'].median():.0f}번")
print(f"정상 거래의 이전 받은 횟수 중앙값: {target.loc[~fraud, 'dest_prev_count'].median():.0f}번")
