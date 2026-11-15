"""PaySim 데이터 살펴보기 (전처리 전에 한 번 실행)

실행 (저장소 맨 위 폴더에서):
    python services/data/explore.py data/raw/PS_20174392719_1491204439457_log.csv

결과로 확인하는 것
  1. 전체 크기, 컬럼 형식, 빈 값
  2. step별 거래 수 -> 학습/검증/시험을 나눌 step 지점 (거래 수 70% / 85%)
  3. 거래 종류별 사기 건수
  4. 보내는 계좌(nameOrig)가 몇 번씩 나오는지 -> 계좌 이력 컬럼을 쓸지 결정
  5. 결제 전 잔액이 0인 거래 비율 -> amount_ratio 계산 방식 결정
  6. 기존 시스템 표시(isFlaggedFraud) 개수
"""
import sys

import pandas as pd

path = sys.argv[1] if len(sys.argv) > 1 else "data/raw/paysim.csv"

# 받는 사람 계좌 이름(nameDest)은 쓰지 않으니 메모리를 아끼려고 빼고 읽어요.
cols = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
        "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud"]
df = pd.read_csv(path, usecols=cols, dtype={"type": "category", "nameOrig": "string"})
total = len(df)


def line(title):
    print("\n" + "=" * 10 + f" {title} " + "=" * 10)


line("1. 전체 크기와 형식")
print(f"거래 수: {total:,}건 / 컬럼 수: {df.shape[1]}")
print(df.dtypes.to_string())
print("빈 값 개수:")
print(df.isna().sum().to_string())
print(f"전체 사기 건수: {int(df['isFraud'].sum()):,}건 ({df['isFraud'].mean():.4%})")

line("2. step(시간)별 거래 수와 나눌 지점")
print(f"step 범위: {df['step'].min()} ~ {df['step'].max()}")
per_step = df.groupby("step").agg(trades=("isFraud", "size"), frauds=("isFraud", "sum"))
cum_ratio = per_step["trades"].cumsum() / total
cut_train = int(cum_ratio[cum_ratio >= 0.70].index[0])
cut_valid = int(cum_ratio[cum_ratio >= 0.85].index[0])
print(f"거래 수 누적 70% 지점: step {cut_train}")
print(f"거래 수 누적 85% 지점: step {cut_valid}")

parts = {
    "학습 (train)": df["step"] <= cut_train,
    "검증 (valid)": (df["step"] > cut_train) & (df["step"] <= cut_valid),
    "시험 (test)": df["step"] > cut_valid,
}
print(f"\n이 지점으로 나누면 (학습: ~{cut_train}, 검증: ~{cut_valid}, 시험: 나머지)")
for name, mask in parts.items():
    n = int(mask.sum())
    f = int(df.loc[mask, "isFraud"].sum())
    print(f"  {name}: 거래 {n:,}건 ({n / total:.1%}), 사기 {f:,}건")

busiest = per_step.sort_values("trades", ascending=False).head(5)
quietest = per_step.sort_values("trades").head(5)
print("\n거래가 가장 많은 step 5개:")
print(busiest.to_string())
print("거래가 가장 적은 step 5개:")
print(quietest.to_string())

line("3. 거래 종류별 사기 건수")
by_type = df.groupby("type", observed=True).agg(trades=("isFraud", "size"), frauds=("isFraud", "sum"))
by_type["fraud_rate"] = (by_type["frauds"] / by_type["trades"]).map("{:.4%}".format)
print(by_type.to_string())

line("4. 보내는 계좌(nameOrig) 등장 횟수")
counts = df["nameOrig"].value_counts()
print(f"서로 다른 계좌 수: {len(counts):,}개")
print(f"한 번만 나온 계좌: {int((counts == 1).sum()):,}개 ({(counts == 1).mean():.2%})")
print(f"두 번 이상 나온 계좌: {int((counts > 1).sum()):,}개")
print(f"가장 많이 나온 계좌의 등장 횟수: {int(counts.max())}번")

line("5. 결제 전 잔액이 0인 거래")
zero = df["oldbalanceOrg"] == 0
print(f"전체 중: {int(zero.sum()):,}건 ({zero.mean():.2%})")
fraud = df["isFraud"] == 1
print(f"사기 거래 중: {int((zero & fraud).sum()):,}건 ({(zero & fraud).sum() / fraud.sum():.2%})")

line("6. 기존 시스템 표시(isFlaggedFraud)")
print(f"표시된 거래: {int(df['isFlaggedFraud'].sum()):,}건")
print("표시 vs 실제 사기 (행: isFlaggedFraud, 열: isFraud):")
print(pd.crosstab(df["isFlaggedFraud"], df["isFraud"]).to_string())
