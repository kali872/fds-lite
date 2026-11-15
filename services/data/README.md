# 데이터 파트 (services/data)

PaySim 원본 데이터를 살펴보고, 모델 학습용 데이터로 전처리하는 코드입니다. (Issue #11)

## 준비

1. 캐글에서 PaySim 데이터를 받습니다: https://www.kaggle.com/datasets/ealaxi/paysim1
2. 압축을 풀어 나온 CSV 파일을 `data/raw/paysim.csv` 이름으로 저장합니다.
   `data/` 폴더는 `.gitignore`로 Git에서 제외되어 있습니다. 데이터 파일은 커밋하지 않습니다.
3. 필요한 라이브러리를 설치합니다.

```bash
pip install -r requirements-data.txt
```

## 실행 (저장소 맨 위 폴더에서)

```bash
python services/data/explore.py        # 데이터 살펴보기
python services/data/explore_dest.py   # 받는 계좌 기록 확인
python services/data/preprocess.py     # 전처리 -> data/processed/에 train/valid/test.csv 생성
```

## 전처리 결과 컬럼

| 컬럼 | 형식 | 설명 | 용도 |
|---|---|---|---|
| `tx_id` | int | 거래 번호 (원본 순서대로 1부터) | 식별용, 모델 입력 X |
| `step` | int | 시간 (1~743, 1시간 단위) | 데이터 나누기용, 모델 입력 X |
| `type` | category | 거래 종류 (TRANSFER, CASH_OUT) | 모델 입력 |
| `amount` | float | 거래 금액 | 모델 입력 |
| `oldbalanceOrg` | float | 결제 전 보내는 사람 잔액 | 모델 입력 |
| `amount_ratio` | float | 금액 ÷ 결제 전 잔액 (잔액이 0이면 빈 값) | 모델 입력 |
| `dest_prev_count` | int | 받는 계좌가 이전 step까지 돈을 받은 횟수 | 모델 입력 |
| `isFraud` | int (0/1) | 사기 여부 | 정답 |
| `isFlaggedFraud` | int (0/1) | 기존 시스템 표시 | 비교용, 모델 입력 X |

### 사용하지 않는 원본 컬럼
- `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest`: 결제 순간에는 알 수 없고, PaySim에서는 사기 여부가 드러나는 값이라 제외
- `nameOrig`: 99.85%가 한 번만 등장해서 계좌 이력으로 쓸 수 없음
- `nameDest`: `dest_prev_count` 계산에만 사용

## 데이터 나누기 (step 기준, 시간 순서)

| 파일 | step | 비고 |
|---|---|---|
| `train.csv` | 1 ~ 323 | 학습 |
| `valid.csv` | 324 ~ 378 | 기준값 조정 |
| `test.csv` | 379 ~ 743 | 최종 평가 (한 번만 사용) |

전체 거래 수 기준 약 70% / 15% / 15% 지점입니다.

## 탐색에서 확인한 것

- 전체 6,362,620건, 빈 값 없음, 사기 8,213건 (0.13%)
- 사기는 `TRANSFER`, `CASH_OUT`에서만 발생 → 이 두 종류만 남김 (`--all-types`로 끌 수 있음)
- 뒤쪽 step은 정상 거래가 크게 줄어서 **test 구간의 사기 비율이 train보다 높습니다.** 정밀도 등을 비교할 때 참고하세요.
- 처음 돈을 받는 계좌(`dest_prev_count = 0`)로 가는 거래의 사기 비율은 약 1.23%로, 이전에 받은 적 있는 계좌(약 0.1~0.17%)보다 7~12배 높습니다.
- 기존 시스템 표시(`isFlaggedFraud`)는 16건뿐(모두 실제 사기)이라 재현율이 약 0.2%입니다. 비교 기준으로는 약하므로 기본 모델(로지스틱 회귀 등)과도 비교하는 것을 권장합니다.

## 실시간 처리와 맞춰야 할 것

`dest_prev_count`는 **같은 step의 거래는 세지 않고 이전 step까지만** 셉니다. 실시간 탐지 서버(Redis)에서도 같은 규칙으로 세야 학습 때와 값이 같아집니다. 또한 test 구간만 재생할 경우, 그 이전 step까지의 받은 횟수를 Redis에 미리 넣어 두어야 합니다.
