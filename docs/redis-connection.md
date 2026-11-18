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

## 6. DB 기준 복구 방식 (2026-11-17 변경)

처리 순서는 다음으로 변경했습니다.

1. HTTP API 어댑터를 통해 DB에서 기존 tx_id 조회.
2. 이미 있으면 저장된 판정을 사용하고, 해당 계좌의 **최신** 복구 상태로 Redis 동기화.
3. 없으면 DB의 최신 계좌 상태를 Redis에 반영하고 특징 계산 및 필요한 모델 판정 수행.
4. 거래 입력 컬럼·판정 결과·복구 상태를 DB의 **하나의 트랜잭션**으로 저장.
5. DB에서 확인된 처리 후 누적 횟수로 Redis를 절대값 동기화.
6. 함수가 성공 반환한 뒤 호출자가 Kafka offset 커밋.

Redis는 더 이상 판정 결과의 원본 저장소가 아닙니다. DB 결과를 먼저 확인하므로
DB 커밋 직후 워커가 꺼지거나 HTTP 응답이 유실되어도 모델을 다시 호출하지 않습니다.
재시도 때 횟수를 +1 하지 않고 DB에 저장된 처리 후 횟수를 적용합니다.
오래된 거래를 재수신할 때에도 DB의 최신 계좌 상태를 사용해 횟수 역행을 방지합니다.

### Python 연결 예시

```python
from services.state.destination_history import DestinationHistory
from services.state.redis_client import create_redis_client

client = create_redis_client()
try:
    state = DestinationHistory(client, "test379-v1")
    result = state.process(transaction, predictor.predict, repository)
    # 여기까지 DB 저장과 Redis 동기화 성공. 이제 이 메시지의 다음 offset을 커밋.
finally:
    client.close()
```

`repository`는 Java HTTP API를 호출하는 어댑터입니다. 현재 실제 Java API에는
아래 복구용 기능이 없어 **운영용 HTTP 어댑터는 아직 구현하지 않았습니다.**
경로를 임의로 만들거나 현재 POST /api/data만으로 복구가 된다고 가정하지 않습니다.
기존의 process(transaction, predict) 호출은 더 이상 지원하지 않습니다.

### DB 담당자와 연결할 인터페이스

Python 인터페이스는 `services/state/durable_processing.py`의 RecoveryRepository입니다.
아래는 메서드 계약이며 HTTP URL이나 공개 JSON 규격을 확정한 것은 아닙니다.

| 메서드 | 필요한 기능 |
|---|---|
| get(run_id, tx_id) | 원본 입력·저장된 판정·해당 거래의 복구 상태 조회. 없으면 None |
| latest(run_id, nameDest) | 해당 실행/수신 계좌의 가장 최근 커밋된 레코드 조회 |
| save(record) | 입력·판정·이력 상태 원자 저장 후 실제 저장된 레코드 반환 |

내부 record는 transaction, fingerprint, previous_count, result, history를 가집니다.
이는 Python 내부 전달 구조입니다. DB에는 합의대로 개별 컬럼으로 저장하고,
조회 응답을 이 구조로 변환하면 됩니다. 기존 판정 결과 JSON의 필드는 바꾸지 않습니다.

복구에 필요한 history 항목:

| 항목 | 의미 |
|---|---|
| run_id | 실행 구분값, Redis와 동일하게 사용 |
| snapshot_sha256 | step 378 초기값 파일의 내용 해시 |
| nameDest | 수신 계좌 |
| count | 현재 거래가 반영된 처리 후 누적 횟수 |
| last_order | [step, 원본 행 번호] |
| last_tx_id | 마지막 반영 거래 ID |

추가로 원본 입력에 대한 fingerprint와 처리 전 previous_count를 보관합니다.
입력 변경 여부와 복구 상태의 일관성을 검증하기 위한 값입니다.

save 구현 시 반드시 지킬 조건:

- DB 커밋이 완료된 뒤에만 성공 응답합니다. 롤백 시 입력·결과·상태 모두 없어야 합니다.
- tx_id 고유키로 중복 INSERT를 거절합니다. 같은 입력이면 get으로 기존 결과를
  조회해 반환합니다. 다른 입력이면 오류이며 기존 결과를 덮어쓰지 않습니다.
- 해당 계좌의 최신 count가 previous_count와 같을 때만 다음 상태로 갱신합니다.
  동일 계좌 동시 처리 충돌은 StateConflict로 변환해 재조회·재계산합니다.
- 최초 계좌 상태는 등록된 초기값을 기준으로 합니다. 최신 상태는 정렬된 숫자
  step/원본 행 번호로 판단하고 tx_id 문자열의 사전순을 사용하지 않습니다.
- run_id와 초기값 해시를 검증합니다. 기존 DB가 tx_id 단독 고유키라면 같은
  데이터셋의 별도 실험을 덮어쓰지 않도록 실행 구분/조회 정책을 함께 정해야 합니다.
- 모델 판정 제외 거래도 count 복구에 필요하므로 입력과 이력 상태를 저장합니다.
  result.status=not_evaluated, prediction=None을 정상 판정(false)과 구분합니다.

HTTP 409를 무조건 성공으로 처리하면 안 됩니다. 중복 ID이면 기존 입력을 조회해
일치 여부를 검사하고, 계좌 상태 경합이면 재시도합니다. 그 밖의 HTTP/DB 오류와
Redis 오류가 나면 Kafka offset을 커밋하지 않습니다. Kafka auto commit은 끕니다.
파티션 내 순차 처리와 Kafka key=nameDest는 그대로 유지합니다. 모델 콜백에는
알림 전송/DB 저장 같은 외부 부수 효과를 넣지 않습니다.

Redis에는 DB 확인 상태만 저장합니다. 초기값과 계좌 count가 누락되면 DB의 최신
상태를 통해 복구하지만, 초기 hash까지 없어졌으면 같은 초기 파일을 복원해야 합니다.
예전 Redis-only 형식의 처리 키는 자동으로 DB 커밋 상태로 간주하지 않고 거절합니다.
기존 데이터를 임의 삭제하지 않습니다. 초기값만 있는 test379-v1은 그대로 사용 가능합니다.

DB가 Redis보다 최신이면 동기화하고, Redis가 DB보다 앞서거나 상태가 불일치하면
처리를 중단합니다. Redis TTL은 없고 noeviction/충분한 메모리가 필요합니다.
Redis Cluster와 계좌별 병렬 처리 성능 최적화는 범위 밖입니다.

## 7. 검증

```bash
.venv/bin/python -m pip install -r requirements-state-test.txt
.venv/bin/python -m unittest discover -s tests -v
# Docker/Redis 실행 시
.venv/bin/python -m scripts.verify_destination_state
```

현재 테스트 31개: 연결 설정 7개 + 이력·DB 복구 24개.
fakeredis와 디스크에 실제 커밋하는 **테스트 전용 SQLite DB**로 검증했습니다.
SQLite는 Java/MySQL을 대체하는 프로젝트 구성 요소가 아니며
`scripts/state_test_repository.py`는 테스트 외 사용하지 않습니다.

주요 검증:

- DB 저장 중 실패 시 결과/이력 롤백, Redis 변경 없음.
- DB 커밋 후 응답 유실 및 Redis 동기화 실패 시 기존 판정 재사용.
- 새 DB 연결과 새 워커 객체에서도 저장 결과로 복구.
- 동기화 후 재수신해도 추가 증가 없음.
- Redis count 삭제 후 다음 거래 또는 오래된 거래 재수신으로 최신 상태 복원.
- PAYMENT 등 미평가 거래의 복구, 충돌 ID·역순·초기값 불일치 거절.

2026-11-17 Docker 실행 후 새 DB 우선 방식의 실제 Redis 스모크 검증을 통과했습니다.
실제 Redis와 임시 SQLite DB, 가짜 모델 콜백으로 중복 재수신·초기값 재적재·결측값,
DB 커밋 후 응답 유실·기존 판정 재사용·Redis 최신 횟수 복원을 확인했습니다.
시연용 test379-v1의 초기값 2,321,022개가 유지되고 테스트 키가 정리된 것도 확인했습니다.
**실제 Java HTTP API/MySQL/LightGBM/Kafka 통합은 아직 미검증입니다.**

### 기존 초기값 적재 기록 (2026-11-16, 이전 방식)

- fds-lite-redis-1에 test379-v1 적재: 계좌 2,321,022개, 합계 5,444,003건.
- hash 길이와 샘플 계좌 횟수 110/107/105 확인. 시연용 실행에는 테스트 거래를 넣지 않음.
- 당시 메모리 약 155.38 MiB, noeviction, AOF 활성, 쓰기 정상.
- 이 기록은 새 DB 우선 방식의 통합 검증 결과가 아닙니다.

이 PC의 기존 Redis만 시작하려면 Docker Desktop 실행 후
`docker start fds-lite-redis-1`을 사용할 수 있습니다. 기존 .env와 볼륨은 보존합니다.
