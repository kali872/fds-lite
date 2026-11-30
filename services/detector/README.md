# 중간 시연용 탐지 워커

`services/detector/worker.py`는 Kafka 거래를 순서대로 읽어 Redis 특징 계산과
공유받은 LightGBM 모델을 호출하고, Java HTTP API의 저장 성공 후 해당 메시지의
다음 offset만 커밋합니다. DB 기반 복구 API는 사용하지 않습니다.

## 준비

저장소 루트에서 실행합니다. 기존 Python 3.9 Redis 가상환경을 덮어쓰지 않고
Python 3.11 전용 환경을 사용합니다.

```bash
python3.11 -m venv .venv-detector
.venv-detector/bin/python -m pip install -r requirements-detector.txt
```

전달받은 `fraud_model.joblib`을 `ml/models/fraud_model.joblib`에 둡니다.
모델 파일과 가상환경은 Git에서 제외됩니다. 모델 파일에 저장된 임계값을 사용하며
예시 임계값 0.7로 대체하지 않습니다. 모델 버전은 파일 SHA-256 앞 12자리로 생성합니다.

Redis 연결 비밀번호는 기존 `.env`를 사용합니다. `.env.example`로 덮어쓰지 않습니다.
아래 선택 설정만 기존 파일에 추가하거나 프로세스 환경 변수로 지정하면 됩니다.

| 환경 변수 | 기본값 |
|---|---|
| KAFKA_BOOTSTRAP_SERVERS | 127.0.0.1:19092 (KAFKA_HOST_PORT 반영) |
| KAFKA_TOPIC | fds.transactions |
| FDS_RUN_ID | test379-v1 |
| KAFKA_GROUP_ID | fds-detector-test379-v1 (기본 run_id에서 생성) |
| FDS_MODEL_PATH | ml/models/fraud_model.joblib |
| FDS_API_URL | http://127.0.0.1:18080/api/data |
| FDS_API_TIMEOUT | 10초 |

같은 Compose 내부에서는 Kafka `kafka:9092`, API `http://api:8080/api/data`,
Redis `REDIS_HOST=redis`, `REDIS_PORT=6379`로 변경합니다.
현재 워커는 호스트 Python 실행을 기준으로 하며 Compose 서비스 추가는 하지 않았습니다.

## 초기값과 Kafka 토픽

Kafka/Redis를 먼저 실행합니다. Redis 초기값은 이 PC에서 `test379-v1`에 이미
적재했습니다. 다른 PC는 전달받은 ZIP/CSV를 다음 명령으로 한 번 적재합니다.

```bash
.venv-detector/bin/python -m services.state.init_history /path/to/redis_init.zip --run-id test379-v1
```

브로커의 임의 토픽 자동 생성은 꺼져 있지만 Compose의 `kafka-init` 서비스가
Kafka 준비 후 `fds.transactions`를 생성합니다. 전송기와 워커는 같은 토픽을 사용합니다.

```bash
docker compose up -d kafka kafka-init
docker compose logs kafka-init
```

초기화 서비스의 Exited (0)은 정상입니다. 새 토픽은 파티션 4개·복제 계수 1이며
기존 토픽에는 변경을 가하지 않습니다. 워커는 초기화가 끝난 뒤 실행합니다.

기존 토픽은 삭제하거나 파티션 수를 변경하지 않습니다. 전송기는 모든 거래 종류를
step 오름차순/같은 step의 원본 행 번호 순으로 보내고 UTF-8 key=`nameDest`를 사용합니다.
현재 초기값 경계상 재생은 step 379부터입니다. 학습용 CSV는 계좌 정보가 없으므로
전송기는 원본 CSV에서 Kafka 거래 JSON을 만들어야 합니다.

## 실행

```bash
.venv-detector/bin/python -m services.detector.worker
# 10건 처리 후 종료하려면
.venv-detector/bin/python -m services.detector.worker --max-messages 10
# 다른 환경 설정 파일 사용
.venv-detector/bin/python -m services.detector.worker --env-file /path/to/demo.env
```

워커를 먼저 실행한 다음 거래 전송기를 실행합니다. `Ctrl+C`로 종료합니다.
auto commit은 꺼져 있고, 성공한 메시지의 파티션/offset만 개별 커밋합니다.
로그에는 거래 ID, 처리 상태, 이전 횟수, 점수, 파티션과 offset이 표시됩니다.

## Java API 요청 계약

PR #14의 README와 동일하게 `POST /api/data`에 원본 거래 8개 항목과 판정 결과를
보냅니다. schema_version도 포함합니다. amount_ratio와 dest_prev_count는 모델
호출에만 사용하고 HTTP 요청이나 DB 원본 거래 컬럼에는 포함하지 않습니다.

```json
{
  "transaction": {
    "schema_version": "1.0",
    "tx_id": "paysim-v1:5444004",
    "step": 379,
    "nameOrig": "Csender",
    "nameDest": "Creceiver",
    "type": "TRANSFER",
    "amount": 181.0,
    "oldbalanceOrg": 181.0
  },
  "detection": {
    "tx_id": "paysim-v1:5444004",
    "risk_score": 0.82,
    "threshold": 0.0007973309146572188,
    "is_suspicious": true,
    "model_version": "lightgbm-5ca7865a18ea",
    "processed_at": "2026-11-18T12:00:00.000Z"
  }
}
```

위 거래/점수/시각은 요청 형식 예시입니다. 실행 시 실제 거래와 판정값을 사용합니다.
잔액 0이면 내부 특징의 amount_ratio는 null, 모델 입력에서는 NaN입니다. HTTP에는 원본 잔액 0만 전달합니다.
성공 응답은 `{"status":"STORED","tx_id":"동일한 거래 ID"}`여야 합니다.

API는 PR #14의 원본 거래 형식이 적용된 버전이어야 합니다. 기존 API의
orig_tx_count/orig_avg_amount 필수 조건은 사용하지 않습니다. 워커 작업 브랜치에
PR #14를 임의 병합하지 않았으므로 실제 실행 환경에는 해당 API와 DB 마이그레이션을
먼저 반영해야 합니다. 승빈님이 수행한 API 실행 확인과 워커 전체 통합 검증은 별개입니다.

TRANSFER/CASH_OUT만 모델 판정과 API 저장을 합니다. 나머지 종류는 Redis 횟수를
갱신하고 `not_evaluated`로 로그를 남긴 뒤 offset을 커밋합니다. 정상 판정을 만들거나
현재 API에 가짜 점수로 저장하지 않습니다. 이 거래들은 현 시연 구성에서 DB/Grafana에
표시되지 않습니다. 전체 거래 저장이 필요하면 API 계약을 추가로 합의해야 합니다.

## 실패와 중복

- 입력 오류, 잘못된 key, 모델 오류, API 오류 시 워커는 멈추고 실패 거래는 커밋하지 않습니다.
- Redis 갱신 후 HTTP 실패 시 재시작하면 Redis의 저장된 판정/횟수를 재사용합니다.
  임계값·모델 버전·판정 시각도 저장해 같은 요청을 재전송합니다.
- HTTP 성공 후 offset 커밋 전 종료되어 같은 거래가 다시 전달되면, 워커가 Redis에 저장한
  동일한 판정을 재전송하고 API는 저장된 내용과 같을 때 `ALREADY_STORED`(HTTP 200)로
  응답합니다. 워커는 이를 저장 성공으로 보고 offset을 커밋하며 DB에는 아무것도 다시 쓰지
  않습니다(알림도 재발송하지 않음). 전송기의 `--duplicate-every` 중복 거래도 같은 경로입니다.
- 같은 `tx_id`인데 내용이 다르면 API는 HTTP 409를 반환하고 워커는 자동 성공 처리하지 않고
  멈춥니다. 예: Redis 실행 키는 사라졌는데 DB에만 이전 결과가 있어 새 판정·처리 시각이
  달라지는 경우. 이때는 사람이 확인합니다.
- 서로 다른 모델이나 별도 실험에서 이력을 섞지 않습니다. 새로운 재생을 위해서는
  run_id와 group_id를 함께 새로 지정하고 초기값을 적재합니다. DB의 tx_id 고유키와
  Kafka 토픽의 기존 로그도 별도 고려해야 하므로 DB 볼륨/토픽을 임의로 삭제하지 않습니다.
- 이전 Redis 실습에서 저장한 결과에는 모델 메타데이터가 없을 수 있습니다.
  그런 거래는 새 실행 ID로 테스트하고 기존 키를 자동 삭제하지 않습니다.

## 검증 범위

```bash
.venv-detector/bin/python -m pip install -r requirements-state-test.txt
.venv-detector/bin/python -m unittest discover -s tests -v
```

테스트 34개 통과. 별도로 실제 공유 모델과 로컬 HTTP 테스트 서버, fakeredis를 사용해
5개 특징·임계값·null·모델 미평가 거래·HTTP 503 후 동일 판정 재사용을 확인했습니다.
2026-11-19 실제 Kafka/Redis, 공유받은 LightGBM 모델, PR #14 Java API, MySQL로
통합 테스트를 통과했습니다. 거래 3건(PAYMENT/TRANSFER/CASH_OUT)을 전송해 미평가
거래 1건의 횟수 반영과 모델 판정 2건의 저장·API 조회를 확인했습니다. 중복 재전송의
HTTP 409는 자동 성공으로 간주하지 않고 offset을 미커밋한 채 종료하는 것도 확인했습니다
(2026-11-30부터 내용이 같은 재전송은 위처럼 `ALREADY_STORED`로 처리하고, 내용이 다른
409만 이 동작을 유지합니다).

테스트는 임시 DB 스키마·사용자·API 컨테이너·Kafka 토픽·Redis 실행 키로 분리했고
해당 리소스를 정리했습니다. 기존 DB, test379-v1 초기값과 시연 이력은 변경하지 않았습니다.
이 검증은 실제 시연용 DB의 마이그레이션 적용이나 Grafana 화면 시연까지 포함하지 않습니다.
외부 Discord 알림은 전송하지 않았습니다.

재실행은 detector Python 환경에서 다음과 같이 합니다. PR #14 코드만 임시 폴더에
추출하므로 현재 작업 브랜치에 해당 PR을 병합하지 않습니다.

```bash
git fetch origin pull/14/head:refs/remotes/origin/pr-14
.venv-detector/bin/python -m scripts.verify_worker_integration
```

Kafka 전송기, Java 스키마 수정, Discord 전송, DB 복구 기능은 이 워커 변경에 포함하지 않습니다.
