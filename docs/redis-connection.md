# C 역할 첫 단계: Python에서 Redis 연결

Redis 연결·연결 확인과 수신 계좌별 횟수 관리 모듈을 제공합니다.
2026-11-16에 전달받은 거래 규격을 반영했습니다. Kafka 수신/오프셋 커밋,
실제 LightGBM 모델 연결, MySQL 저장과의 통합은 아직 구현하지 않았습니다.

## 1. 개발 환경

저장소 루트에서 실행합니다. 이번 연결 모듈은 현재 Mac의 Python 3.9와 호환되는
패키지 버전을 사용하며, 프로젝트 전체의 Python 버전을 확정한 것은 아닙니다.
시스템 Python에 설치하지 않고 프로젝트 전용 가상환경을 사용합니다.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-state.txt
```

가상환경이 이미 있으면 다시 만들 필요가 없습니다. Windows PowerShell에서는
`.venv/bin/python` 대신 `.venv\Scripts\python.exe`를 사용하거나 WSL2를 사용합니다.

## 2. Redis 실행과 Python 검사

기존 Compose 볼륨을 사용하는 경우 **기존 .env를 보존**합니다. 예시 비밀번호로
덮어쓰면 실행 중인 Redis와 맞지 않을 수 있습니다. 새로운 팀원은 README의 최초 설정을 따릅니다.

```bash
docker compose up -d --wait redis
.venv/bin/python -m services.state.check_connection
```

예상 출력:

```text
PASS Python -> Redis PING: True
PASS study key SET/GET
PASS study key cleanup
```

매번 UUID가 붙은 `study:c:connection:*` 키를 만들고 그 키만 삭제합니다.
기존 키를 덮어쓰지 않도록 NX를 사용하고, 프로세스가 중단될 때를 대비해 TTL 60초를 둡니다.
전체 DB 삭제 명령은 사용하지 않습니다. 이 검사는 계좌 이력이나 멱등성 구현이 아닙니다.

## 3. 코드에서 사용하는 법

```python
from services.state.redis_client import create_redis_client

client = create_redis_client()
try:
    print(client.ping())  # True
finally:
    client.close()
```

설정은 저장소 루트의 `.env`를 읽고, 같은 이름의 프로세스 환경 변수가 있으면
환경 변수 값을 우선합니다. 파일을 셸 코드로 실행하지 않으며 비밀번호를 출력하지 않습니다.
설정 파일의 `${...}` 문자열도 자동 확장하지 않고 문자 그대로 처리합니다.

| 실행 위치 | REDIS_HOST | 사용할 포트 |
|---|---|---|
| 현재 PC의 Python | 기본값 `127.0.0.1` | `REDIS_PORT`가 없으면 `REDIS_HOST_PORT`, 기본 16379 |
| 향후 워커 컨테이너 | 환경 변수 `redis`로 설정 | `REDIS_PORT=6379`로 명시 |

`REDIS_DB` 기본값은 0입니다. 비밀번호가 없거나 포트 값이 잘못되면 연결 전에 오류를 냅니다.
연결·명령 timeout은 각각 3초입니다. 이 연결 설정은 현재 로컬 Compose용이며 TLS 설정을 포함하지 않습니다.

## 4. 서버 없이 실행하는 테스트

```bash
.venv/bin/python -m unittest discover -s tests -v
```

환경 변수 우선순위·호스트/컨테이너 포트·잘못된 설정·실패 시 실습 키 정리를 검사합니다.
실제 Redis 동작은 별도로 위 연결 확인 명령을 실행해야 합니다.

## 문제 해결

- 접속 실패: Docker 실행 → `docker compose ps` → Redis 상태 → 호스트/포트 순서로 확인합니다.
- 인증 실패: `.env`의 REDIS_PASSWORD가 실행 중인 Redis와 같은지 확인합니다. 비밀번호를 캡처해 공유하지 마세요.
- 모듈을 찾지 못함: 저장소 루트에서 `.venv/bin/python -m ...` 형식으로 실행했는지 확인합니다.

참고: [redis-py 연결](https://redis.io/docs/latest/develop/clients/redis-py/connect/),
[python-dotenv](https://pypi.org/project/python-dotenv/1.1.1/).

## 5. step 378 초기값 적재

새 테스트 실행은 고유한 `run-id`를 지정합니다. 같은 실험을 재시작할 때는 같은
값을 사용합니다. 예시는 `test379-v1`입니다. 원본 ZIP/CSV는 Git에 추가하지 않습니다.

```bash
docker compose up -d --wait redis
.venv/bin/python -m services.state.init_history "/Users/kimyoonjae/Downloads/redis_init.zip" --run-id test379-v1
```

팀원은 경로를 자신이 받은 ZIP 또는 CSV 경로로 바꾸면 됩니다.
CSV 열은 `nameDest,count`이며 기본 경계는 step 378입니다. 실제 받은 파일을 검사한 결과:

- 계좌 2,321,022개, 이전 거래 횟수 합계 5,444,003건
- CSV SHA-256: `7f17714f319d726437ba86f27f55a912ad75049d62cc813a474fa61c87a2147b`

배치 단위로 임시 hash에 적재한 뒤 검증이 완료되어야 준비 상태를 공개합니다.
같은 실행에 같은 파일을 다시 적재하면 기존 결과를 반환하며 처리 중 횟수를
덮어쓰지 않습니다. 다른 초기값이면 거절합니다. 비정상 종료로 남은 비공개 seed는
처리에 사용하지 않으며 자동으로 기존 데이터 전체를 지우지 않습니다.

초기값이 준비되지 않은 실행과 step 378 이하의 입력은 처리하지 않습니다.
초기 파일에 없는 수신 계좌는 0부터 시작합니다. 이 초기값은 과거 건수만 담으므로
과거 거래 ID의 중복 목록이나 Kafka 오프셋을 복구하는 자료는 아닙니다.

## 6. 탐지 담당자 연결 방법

```python
from services.state.redis_client import create_redis_client
from services.state.destination_history import DestinationHistory

client = create_redis_client()
try:
    state = DestinationHistory(client, "test379-v1")
    result = state.process(transaction, predictor.predict_one)
    # result를 tx_id 기준으로 MySQL에 중복 없이 저장한 뒤 Kafka offset 커밋.
finally:
    client.close()
```

`transaction`은 schema_version, tx_id, step, nameOrig, nameDest, type, amount,
oldbalanceOrg를 가진 거래 JSON입니다. 금액은 JSON 숫자입니다.
`predictor.predict_one`은 여기서 새로 구현한 모델이 아니라 담당자가 연결할 콜백입니다.
이 콜백은 다음 5개만 받습니다.

`type, amount, oldbalanceOrg, amount_ratio, dest_prev_count`

- 비율 계산은 거래 JSON만 사용합니다. Redis는 dest_prev_count 조회에 사용합니다.
- 잔액 0이면 모델 콜백에는 NaN, 저장용 result.features에는 null을 전달합니다.
- 모델 콜백 반환값은 JSON 직렬화 가능한 판정 결과여야 합니다.
- TRANSFER/CASH_OUT만 콜백 실행; 나머지는 status=not_evaluated, prediction=null.
  이는 모델이 정상 판정했다는 뜻이 아닙니다. 모든 종류의 거래가 횟수를 올립니다.
- Redis에는 현재 거래 직전 횟수로 만든 결과와 갱신한 횟수를 함께 기록합니다.
  동일 ID/내용 재수신 시 저장된 결과를 반환하므로 MySQL 재저장도 가능합니다.
- 같은 ID의 내용 변경, 초기값 경계 중복, 계좌별 역순 입력은 거절합니다.
- 입력 오류 정책은 팀 합의 전입니다. 현재 모듈은 누락·잘못된 타입·음수·비유한
  숫자 등을 ValueError로 거절하며 횟수를 올리지 않습니다. 격리 토픽 전송은 미구현입니다.

Kafka key=nameDest와 파티션 내 순차 처리가 전제입니다. 실패 거래를 건너뛰고 같은
계좌의 다음 거래부터 처리하면 안 됩니다. 동일 step은 원본 행 번호 순서를 따릅니다.
동시 수정 시 WATCH로 재시도하므로 콜백에서 알림 전송/DB 저장 같은 외부 작업을
실행하지 않습니다. 충돌 횟수 제한이나 연결 오류가 나면 offset을 커밋하지 않고
같은 거래를 재시도해야 합니다.

이 모듈의 보장 범위는 단일 Redis 안의 상태입니다. MySQL 저장·Kafka 커밋과의
통합 트랜잭션은 아닙니다. Redis 상태가 보존된 재시작은 지원하지만 Redis 볼륨 자체를
잃었을 때의 재생 복구는 별도로 설계해야 합니다. TTL은 없으며 메모리 부족이나 키
축출로 상태가 사라지지 않게 용량·noeviction 정책을 확인해야 합니다. 처리량과 메모리는
실제 서버에서 측정해야 하며 Redis Cluster 모드는 지원하지 않습니다.

WATCH 참고: [Redis 공식 트랜잭션 문서](https://redis.io/docs/latest/develop/clients/redis-py/transpipe/).

## 7. 상태 처리 테스트

```bash
.venv/bin/python -m pip install -r requirements-state-test.txt
.venv/bin/python -m unittest discover -s tests -v
```

연결 설정 테스트 7개와 상태 처리 테스트 14개입니다. 상태 처리는 fakeredis로 검증하며,
실제 Redis의 영속성·메모리·성능 검증을 대체하지 않습니다.

실제 Redis 검증은 다음 명령으로 재실행할 수 있습니다. UUID가 붙은 임시 실행에
샘플 이력을 적재하고 테스트 후 해당 실행의 키만 삭제합니다. 모델은 가짜 콜백입니다.

```bash
.venv/bin/python -m scripts.verify_destination_state
```

### 실제 적재 및 검증 결과 (2026-11-16)

- `fds-lite-redis-1`에 `test379-v1` 초기값 적재 완료: 계좌 2,321,022개.
- 이전 거래 합계 5,444,003건. 초기 파일 재적재 시 메타데이터와 이력이 그대로 유지됨.
- 실제 hash 길이 및 샘플 계좌 횟수 110/107/105 확인.
- 별도 smoke 실행으로 중복 재수신, 판정 제외 거래 횟수 증가, 재초기화 및 객체 재생성,
  null/NaN 변환, ID 충돌 거절, 모델 오류 후 재시도 검증 통과.
- smoke 키는 정리했으며 `test379-v1`에는 초기값만 존재하고 처리한 거래는 없음.
- 검증 시 Redis 전체 메모리 약 155.38 MiB, noeviction, AOF 활성, 쓰기 상태 정상.
- Redis 서버/볼륨 장애 복구와 Kafka/실제 모델/MySQL 통합은 미검증.

이 PC의 루트 `.env`에는 Compose가 요구하는 MySQL 변수가 일부 없어 Compose 전체
설정 해석이 실패하지만, 기존 `fds-lite-*` 컨테이너들은 실행 중입니다. 기존 Redis만
다시 시작할 때는 `docker start fds-lite-redis-1`을 사용할 수 있습니다. 이를 해결하려고
기존 DB 볼륨의 비밀번호를 바꾸거나 `.env`를 예시 파일로 덮어쓰지 않습니다.
