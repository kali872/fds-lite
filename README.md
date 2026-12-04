# FDS-Lite

실시간 결제 이상거래 탐지 시스템 — 오픈소스SW실습 팀 프로젝트.

PaySim 거래 데이터를 Kafka로 흘려 보내고, Redis에 쌓은 계좌 이력과 LightGBM 모델로 이상거래를 판정해 MySQL에 저장하며, Grafana와 Discord로 결과를 보여 주는 로컬 개발용 시스템입니다. 모든 구성 요소는 Docker Compose로 실행합니다.

## 전체 구조

```text
 거래 전송기          Kafka            탐지 워커                 Dashboard API         MySQL
 (replayer)  ───▶  fds.transactions ───▶ (Redis 이력 + LightGBM) ───▶ POST /api/data ───▶ 거래·판정 저장
                  (key = nameDest,            │                          │
                   파티션 4개)                 ▼                          ├─▶ Alert ──▶ Discord 알림
                                            Redis                       └─▶ Grafana (MySQL 조회)
                                       (수신 계좌별 받은 횟수)
```

1. **거래 전송기**가 PaySim 거래를 거래 JSON으로 바꿔 Kafka에 보냅니다. 키는 받는 계좌(`nameDest`)입니다.
2. **탐지 워커**가 거래를 읽어 Redis에서 받는 계좌의 이전 수신 횟수(`dest_prev_count`)를 조회하고 모델로 판정합니다. 판정과 횟수 갱신은 함께 기록되며, API 저장이 확인된 뒤에만 Kafka offset을 커밋합니다.
3. **Dashboard API**가 거래와 판정 결과를 한 트랜잭션으로 MySQL에 저장하고, 이상거래이면 Alert 서비스로 Discord 알림을 보냅니다.
4. **Grafana**가 MySQL을 읽어 집계를 보여 줍니다.

모델 판정은 사기가 발생하는 `TRANSFER`, `CASH_OUT` 거래에만 합니다. 나머지 거래 유형은 Redis의 받은 횟수만 갱신하고 DB·Grafana에는 저장하지 않습니다.

### 역할

| 역할 | 담당 영역 | 위치 |
|---|---|---|
| A | PaySim 전처리, Kafka 거래 전송기 | `services/data/` |
| B | LightGBM 탐지 모델 | `ml/` |
| C | Redis 계좌 이력, 탐지 워커 | `services/state/`, `services/detector/` |
| D | API, MySQL, Grafana, Discord 알림 | `dashboard/` |
| E | Docker 환경, CI, PR 리뷰·병합 | `compose.yaml`, `.github/` |

## 준비

- Git
- Docker Desktop 또는 Docker Engine, Docker Compose v2 이상 (`docker compose` 명령)
- 최초 실행 시 이미지 다운로드를 위한 인터넷 연결
- Windows에서는 Docker Desktop을 실행한 뒤 PowerShell에서 명령을 실행할 수 있습니다.

Docker가 실행 중이어야 합니다. 메모리가 부족하면 Docker Desktop의 메모리 할당을 확인하세요.
이미지 버전과 실행 설정은 `compose.yaml`에 고정되어 있습니다.

## 최초 설정

```bash
git clone https://github.com/kali872/fds-lite.git
cd fds-lite
git switch develop
cp .env.example .env
```

`.env`의 예시 비밀번호를 각자 다른 값으로 변경하세요. MySQL 앱 계정과 root 비밀번호도 다르게 설정합니다. Git에는 `.env.example`만 공유합니다. 이미 `.env`가 있으면 복사 명령으로 덮어쓰지 마세요.

기존 클론에서 MySQL 환경 변수가 빠졌다면 [MySQL 개발 환경 안내](docs/mysql-setup.md)를 확인합니다.

## 전체 서비스 실행

저장소 루트에서 다음 명령을 실행합니다.

```bash
docker compose config --quiet
docker compose up --build
```

Kafka·Redis·MySQL·Dashboard API·Alert·Grafana와 탐지 워커가 한 번에 실행됩니다. API는 별도 프로필 선택 없이 기본 실행 대상이며, MySQL이 healthy 상태가 된 뒤 시작됩니다. 거래 전송기는 필요할 때만 실행하므로(`replay` 프로필) 아래 "거래 흘려보내기"에서 따로 실행합니다. 워커는 모델 파일과 Redis 초기값이 준비되어야 정상 동작하므로 아래 절차를 먼저 확인하세요. 처음 실행할 때는 필요한 Docker 이미지와 Maven/Java 빌드 이미지를 내려받으므로 시간이 걸릴 수 있습니다.

종료하려면 `Ctrl+C`를 누르거나 다른 터미널에서 다음을 실행합니다.

```bash
docker compose down
```

데이터 볼륨은 기본 `down` 명령으로 삭제되지 않습니다. `down -v`는 MySQL·Redis·Grafana·Kafka의 저장 데이터를 삭제하므로 사용 전에 백업과 삭제 대상을 확인하세요.

## 전체 흐름 실행 (end-to-end)

### 웹 화면으로 시연하기

```bash
scripts/start_demo.sh            # Docker 확인 -> 환경 점검 -> 서비스 실행 -> 웹 화면 열기
scripts/start_demo.sh stop       # 중지 (데이터는 유지)
```

처음 켜는 컴퓨터에서 Redis 초기값이 비어 있으면 `--seed <초기값.zip 또는 .csv>`를 붙여 한 번 적재합니다. 웹 화면은 `http://127.0.0.1:18090`(포트는 `.env`의 `WEB_HOST_PORT`)입니다.

탐지 Worker는 시연 스크립트가 기본 4개로 켭니다(Kafka 파티션이 4개라 4개까지만 효과가 있습니다). 수를 바꾸려면 `WORKER_REPLICAS=2 scripts/start_demo.sh`처럼 실행하거나 `.env`에 `WORKER_REPLICAS=2`를 적습니다. `docker compose up -d`만 쓰면 기본 1개입니다.

- **PaySim 실제 데이터와 정답**: 화면은 `data/raw/paysim.csv`의 실제 거래를 이어서 보냅니다. 보내기 전에 전송할 거래 수, 모델 판정 대상 수, 정답이 사기인 건수와 예시 거래를 정답과 함께 보여줍니다. 한 번 보낸 구간 다음부터 이어서 전송합니다.
- **설명 모드**: 거래 종류(사기/정상)를 고르면 다음에 보낼 PaySim 거래와 정답이 먼저 표시되고, `실행`을 누르면 그 거래 1건이 Kafka → Redis → 모델 → DB → 알림 5단계를 지나는 모습과 정답 일치 여부가 표시됩니다.
- **부하 모드**: 전송 속도(100/1,000/5,000건/초)와 총 건수를 고르고 `실행`을 누르면 실제 데이터를 그 속도로 보냅니다. 입력/처리 그래프, 대기 건수, 이상 거래 목록, 끝나면 `탐지 결과 vs 정답`(잡음/놓침/오탐)이 나옵니다.
- Discord 알림은 `.env`의 `DISCORD_WEBHOOK_URL`이 있어야 실제로 전송됩니다. 비어 있으면 화면에는 "알림 요청"까지만 표시됩니다.

### 준비물

| 준비물 | 위치 | 구하는 방법 |
|---|---|---|
| 학습된 모델 | `ml/models/fraud_model.joblib` | 모델 담당(B)에게 파일을 받습니다. `.gitignore`로 Git에서 제외되어 있습니다. |
| PaySim 원본 | `data/raw/paysim.csv` | [Kaggle PaySim](https://www.kaggle.com/datasets/ealaxi/paysim1)에서 받습니다. 약 470MB, Git 제외 |
| Redis 초기값 | `redis_init.zip` 등 | 전처리(`python services/data/preprocess.py`)가 만드는 `redis_dest_counts_until_step378.csv` 또는 전달받은 ZIP |

저장소를 macOS의 Desktop·Documents처럼 iCloud로 동기화되는 폴더에 두지 마세요. Docker 바인드 마운트가 `Input/output error`로 실패할 수 있습니다. 홈 아래 `~/dev/` 같은 경로를 권장합니다.

### 실행 순서

```bash
# 1. 전체 서비스 실행 (워커 포함)
docker compose up -d --build --wait

# 2. Redis 초기값 적재 (최초 1회, 재생 구간 이전인 step 1~378의 계좌별 받은 횟수)
docker compose run --rm --no-deps -v /경로/redis_init.zip:/seed/redis_init.zip:ro \
  worker python -m services.state.init_history /seed/redis_init.zip --run-id test379-v1

# 3. 인프라 점검
python3 scripts/smoke.py
```

`--run-id`는 `.env`의 `FDS_RUN_ID`(기본 `test379-v1`)와 같아야 합니다. 초기값은 한 번만 적재하면 됩니다.

### 거래 흘려보내기

```bash
# 초당 100건으로 1,000건 전송 (기본은 test 구간 step 379부터)
docker compose run --rm replayer --rate 100 --limit 1000

# 이어서 다른 구간을 보내려면 시작 step을 지정합니다
docker compose run --rm replayer --start-step 380 --rate 300 --limit 3000
```

`--rate 0`은 속도 제한 없이 보냅니다. 같은 구간을 다시 보내면 중복 거래로 처리됩니다(아래 "중복 거래 처리").

### 결과 확인

```bash
docker compose logs -f worker               # 거래별 처리 상태(evaluated / not_evaluated)와 점수
curl http://localhost:18080/api/query/suspicious   # 이상거래로 판정된 거래
```

Grafana(`http://localhost:13000`)의 `FDS Transaction Dashboard`에서 집계를 볼 수 있고, `GroundTruthData`와 `tx_id`로 조인하면 정답과 비교할 수 있습니다. Discord 알림은 `.env`의 `DISCORD_WEBHOOK_URL`을 설정해야 실제로 발송되며, 비어 있으면 알림 서비스가 `503`을 반환하고 저장은 그대로 진행됩니다.

### 중복 거래 처리

같은 `tx_id`는 한 번만 저장됩니다. 워커가 재시작되거나 같은 거래가 다시 전달되면 API는 저장된 내용과 비교해 같으면 `ALREADY_STORED`(HTTP 200, DB 변경·알림 없음)로, 다르면 `409`로 응답합니다. `409`가 나면 워커는 offset을 커밋하지 않고 멈추며 사람이 확인해야 합니다. 자세한 동작은 [탐지 워커 안내](services/detector/README.md)를 참고하세요.

## 서비스 접속

| 서비스 | 내 PC에서 접근 | Compose 내부에서 접근 |
|---|---|---|
| Kafka | `127.0.0.1:19092` | `kafka:9092` |
| Redis | `localhost:16379` | `redis:6379` |
| MySQL | `localhost:13306` | `mysql:3306` |
| Dashboard API | `http://localhost:18080` | `api:8080` |
| Grafana | `http://localhost:13000` | `grafana:3000` |

호스트 포트는 `.env`에서 변경할 수 있습니다. API 호스트 포트는 `API_HOST_PORT`(기본값 `18080`)입니다. 컨테이너 간 접속에 `localhost`를 쓰면 해당 컨테이너 자신을 가리키므로 Compose 서비스 이름을 사용하세요. 포트는 모두 `127.0.0.1`에만 공개됩니다.

## Kafka 거래 토픽 초기화

Compose 실행 시 `kafka-init`이 Kafka의 healthy 상태를 기다린 뒤 `fds.transactions`를
파티션 4개·복제 계수 1로 생성합니다. 기존 토픽은 `--if-not-exists`로 유지하며
데이터를 삭제하거나 파티션 수를 바꾸지 않습니다. 설정은 `.env`의 `KAFKA_TOPIC`으로
변경할 수 있으며 전송기·워커도 같은 토픽을 사용해야 합니다.

```bash
docker compose up -d kafka kafka-init
docker compose logs kafka-init
```

초기화가 끝난 `kafka-init`의 `Exited (0)`은 정상입니다. 실패 시에는 로그를 확인하고
`docker compose run --rm kafka-init`으로 재실행할 수 있습니다. 재실행해도 기존 거래는
유지됩니다. Python 호스트 주소는 `127.0.0.1:19092`, Compose 내부 주소는 `kafka:9092`입니다.

## Dashboard API

API 소스는 `dashboard/API`의 Spring Boot 프로젝트이며 Java 17을 기준으로 빌드됩니다. Dockerfile이 Maven과 Java 17 빌드 환경을 컨테이너 안에서 준비하므로, Docker Compose로 실행할 때 호스트 PC에 별도의 Maven 설치는 필요하지 않습니다.

### 데이터 수신

`POST http://localhost:18080/api/data`에 탐지 결과와 거래 정보를 하나의 JSON 요청으로 전송합니다. 두 객체의 `tx_id`는 같아야 합니다.

```json
{
  "detection": {
    "tx_id": "paysim-v1:3",
    "risk_score": 0.7,
    "threshold": 0.7,
    "is_suspicious": true,
    "model_version": "lightgbm-v1",
    "processed_at": "2026-11-13T06:00:00Z"
  },
  "transaction": {
    "schema_version": "1.0",
    "tx_id": "paysim-v1:3",
    "step": 1,
    "nameOrig": "C1305486145",
    "nameDest": "C553264065",
    "type": "TRANSFER",
    "amount": 181.0,
    "oldbalanceOrg": 181.0
  }
}
```

`POST /api/data`는 두 테이블에 데이터를 하나의 DB 트랜잭션으로 저장합니다. 필수 값이 없거나 두 `tx_id`가 다르면 요청을 거부하고, 이미 저장된 `tx_id`이면 중복으로 처리합니다. 저장된 내용과 완전히 같은 요청이 다시 오면 `200`과 `ALREADY_STORED`로 응답하고(DB 변경·알림 없음), 내용이 다르면 `409`로 거부합니다.

### 조회 API

- `GET /api/query/step/{step}` — Step 번호로 조회
- `GET /api/query/type/{type}` — 거래 유형으로 조회
- `GET /api/query/suspicious` — `is_suspicious = TRUE` 또는 `risk_score >= threshold`인 거래 조회

### CMD 대화형 조회 메뉴

전체 프로그램을 `docker compose up --build`로 실행하면 Dashboard API도 MySQL 준비 후 자동으로 시작됩니다. API를 조회할 때는 CMD에서 다음 파일을 실행하세요.

```cmd
dashboard\cli\dashboard-cli.cmd
```

실행하면 다음 메뉴가 나타납니다.

```text
================================
       FDS Dashboard CLI
================================

1. Step별 거래 조회
2. 거래 유형별 조회
3. 이상 거래 조회
0. 종료

선택:
```

메뉴에서 번호를 입력하면 필요한 검색 조건을 추가로 묻고, API 조회 결과를 표로 출력합니다. API 기본 주소는 `http://localhost:18080`입니다. 다른 주소를 사용할 경우 실행 파일 뒤에 주소를 인자로 전달할 수 있습니다.

```cmd
dashboard\cli\dashboard-cli.cmd http://localhost:18080
```

기본 주소(`/`)는 웹 페이지가 아니므로 브라우저에서 404가 표시될 수 있습니다. CLI는 실제 조회 API 경로를 호출합니다. 원한다면 `curl.exe`로 각 API를 직접 호출하는 것도 가능합니다.

데이터 저장 예시(한 줄 그대로 CMD에 붙여넣기):

```cmd
curl.exe -i -X POST http://localhost:18080/api/data -H "Content-Type: application/json" -d "{\"detection\":{\"tx_id\":\"cmd-test-0001\",\"risk_score\":0.82,\"threshold\":0.7,\"is_suspicious\":true,\"model_version\":\"lightgbm-v1\",\"processed_at\":\"2026-11-14T08:00:00Z\"},\"transaction\":{\"schema_version\":\"1.0\",\"tx_id\":\"cmd-test-0001\",\"step\":1,\"nameOrig\":\"C1305486145\",\"nameDest\":\"C553264065\",\"type\":\"TRANSFER\",\"amount\":181.0,\"oldbalanceOrg\":181.0}}"
```

성공하면 저장 응답이 반환됩니다. 같은 `tx_id`를 내용까지 같게 다시 보내면 `ALREADY_STORED`로 응답하고, 내용이 다르면 `409`로 거부됩니다. `cmd-test-0001`은 테스트용 ID이므로 실제 데이터에 사용할 때는 고유한 ID로 바꾸세요.

### Grafana

브라우저에서 `http://localhost:13000`으로 접속합니다. 로그인 계정은 `.env`의 `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`입니다. `FDS MySQL` 데이터 소스와 `FDS Transaction Dashboard` 대시보드는 파일로 자동 프로비저닝됩니다.

대시보드의 데이터는 `DetectionData`와 `TransactionData` 테이블에서 조회합니다. 데이터가 아직 수신되지 않았다면 패널에 0 또는 데이터 없음으로 표시될 수 있습니다.

## 데이터베이스 및 보존

- MySQL 8.4.11은 앱 계정과 별도의 `grafana_reader` 읽기 전용 계정을 사용합니다. `MYSQL_DATABASE`에는 영문·숫자·밑줄만 사용합니다.
- `DetectionData`에는 탐지 점수·임계값·이상거래 판정·모델 버전·처리 시각을 저장합니다.
- `TransactionData`에는 `schema_version`, `tx_id`, `step`, `nameOrig`, `nameDest`, `type`, `amount`, `oldbalanceOrg`를 저장합니다.
- 두 테이블은 `tx_id`를 기본 키로 사용하며 API는 동일한 `tx_id`의 두 레코드를 함께 저장합니다.
- MySQL 초기화 SQL은 비어 있는 `mysql_data` 볼륨에서 최초 실행될 때 적용됩니다. 이미 사용 중인 볼륨에는 초기화 SQL이 다시 실행되지 않습니다.
- 기존 `mysql_data` 볼륨을 새 거래 데이터 형식으로 전환하려면 아래의 **기존 DB 업데이트** 절차를 실행하세요. 볼륨을 삭제할 필요는 없습니다.
- 기존 `TradeData` 테이블은 대시보드 데이터 소스로 사용하지 않습니다.

### 기존 DB 업데이트

기존 사용자의 `TransactionData`에는 이전 형식의 `amount_ratio`, `dest_prev_count` 열이 있을 수 있습니다. 새 형식은 `schema_version`, `step`, `nameOrig`, `nameDest`를 사용하므로 기존 볼륨을 사용하는 경우 마이그레이션을 한 번 실행해야 합니다.

**마이그레이션은 기존 거래 행을 삭제하지 않습니다.** 기존 DB에서 복구할 수 없는 `step`, `nameOrig`, `nameDest` 값은 `NULL`로 유지되고 `schema_version`은 `legacy`로 표시됩니다. 새로 입력하는 데이터는 API에서 모든 필드를 검증합니다. 이전 형식의 `amount_ratio`, `dest_prev_count`, `orig_tx_count`, `orig_avg_amount` 열은 제거됩니다. 실행 전에 반드시 DB 백업을 권장합니다.

저장소 루트에서 PowerShell을 열고 다음 순서로 실행합니다. **기존 MySQL 컨테이너에는 새 `dashboard/database/migrations` 폴더의 마운트가 반영되지 않았을 수 있으므로, 마이그레이션 스크립트를 실행하기 전에 MySQL 컨테이너를 먼저 재생성해야 합니다.** `compose.yaml`의 다음 바인드 마운트가 새 컨테이너에 연결됩니다.

```yaml
- ./dashboard/database/migrations:/opt/fds/mysql-migrations:ro
```

```powershell
# 1. DB를 사용하는 API를 먼저 중지
docker compose stop api

# 2. MySQL 컨테이너만 재생성 (mysql_data 볼륨은 유지됨)
docker compose up -d --force-recreate mysql

# 3. MySQL이 정상 상태가 될 때까지 대기
docker compose ps mysql

# 4. 새로 마운트된 마이그레이션 SQL 실행
powershell -ExecutionPolicy Bypass -File .\dashboard\database\update-schema.ps1

# 5. 마이그레이션 완료 후 API 재빌드 및 실행
docker compose up -d --build api
```

3단계에서 MySQL의 상태가 `healthy`인지 확인한 다음 4단계를 실행하세요. 이 과정에서 컨테이너만 재생성하며, **`mysql_data` 볼륨은 삭제하지 않으므로 기존 DB 데이터는 유지됩니다.** `docker compose down -v`는 사용하지 마세요.

마이그레이션 SQL은 `dashboard/database/migrations/002-restore-step-and-account-fields.sql`입니다. 열 존재 여부를 확인해 변경하므로 재실행에도 대응하도록 작성했습니다.

### 실행 후 정답 데이터 입력

최초 MySQL 볼륨 생성 시에는 `03-create-ground-truth-data.sql`이 자동 실행됩니다. 기존 볼륨에서는 이 초기화 파일이 자동으로 재실행되지 않으므로, 정답 데이터를 나중에 추가하려면 아래 명령을 실행합니다.

```powershell
powershell -ExecutionPolicy Bypass -File .\dashboard\database\load-ground-truth.ps1
```

이 명령은 `dashboard/database/init/03-create-ground-truth-data.sql`의 데이터를 `GroundTruthData` 테이블에 입력합니다. SQL은 `INSERT IGNORE`를 사용하므로 이미 존재하는 `tx_id`는 건너뛰고, 아직 없는 `tx_id`만 추가합니다. 따라서 동일한 명령을 다시 실행해도 기존 정답 레이블을 덮어쓰지 않습니다.
- Redis는 비밀번호 인증과 AOF 저장을 사용합니다. Kafka는 단일 노드 KRaft 구성입니다.
- Grafana 설정은 `grafana_data` 볼륨에 보존됩니다.

| Named volume | 보존 데이터 |
|---|---|
| `kafka_data` | Kafka 로그와 KRaft 메타데이터 |
| `redis_data` | Redis AOF |
| `mysql_data` | MySQL 데이터 (`/var/lib/mysql`) |
| `grafana_data` | Grafana 내부 DB·사용자 설정 |

볼륨의 실제 이름에는 Compose 프로젝트 이름(`fds-lite`)이 붙습니다.

## 검증

기본 인프라의 연결 검사는 저장소 루트에서 실행합니다.

```bash
python3 scripts/smoke.py
```

이 스크립트는 MySQL 인증 쿼리, Redis SET/GET, Kafka 임시 Topic 송수신, Grafana HTTP와 Grafana→MySQL 연결을 확인합니다. API의 데이터 수신·조회 기능은 별도로 API 요청을 보내 확인해야 합니다.

## 문제 해결

- Docker daemon 연결 오류: Docker Desktop 또는 Docker Engine을 먼저 실행합니다.
- Compose 설정 오류: `docker compose config`로 오류가 발생한 항목을 확인합니다.
- 포트 충돌: `.env`의 해당 `*_HOST_PORT` 또는 `API_HOST_PORT`를 변경합니다.
- 서비스가 unhealthy: `docker compose ps`와 `docker compose logs --tail=100 <서비스명>`으로 확인합니다. 로그를 공유하기 전 비밀값을 지우세요.
- API 빌드 실패: `docker compose build api`로 빌드 로그를 확인합니다. API Dockerfile은 Java 17 기반 빌드 환경을 사용합니다.
- 기존 MySQL 볼륨에서 계정 비밀번호를 `.env`만 수정해도 DB 계정 비밀번호는 바뀌지 않습니다.
- `GRAFANA_DB_PASSWORD`를 변경할 때는 MySQL의 `grafana_reader` 비밀번호도 함께 변경해야 합니다. 기존 볼륨의 계정 변경은 MySQL에 접속해 별도로 처리해야 합니다.
- Grafana 관리자 비밀번호도 기존 내부 DB가 있으면 `.env` 변경만으로 재설정되지 않습니다.
- MySQL 로그에 `mysql-entrypoint.sh: Input/output error`가 보이면 저장소가 iCloud 동기화 폴더(Desktop 등)에 있는지 확인하고 `~/dev/` 같은 경로로 옮깁니다.
- 워커가 `Cached result has no model metadata` 등으로 멈추면 새 `FDS_RUN_ID`와 `KAFKA_GROUP_ID`로 새 실행을 시작하고 Redis 초기값을 다시 적재합니다. 기존 키와 토픽은 임의로 삭제하지 않습니다.
- 워커가 `API HTTP 409`로 멈추면 같은 `tx_id`에 내용이 다른 데이터가 이미 저장된 것입니다. 원인을 확인한 뒤 새 실행으로 분리합니다.

## 저장소 구조

```text
compose.yaml          전체 서비스 정의 (kafka, redis, mysql, api, alert, worker, grafana, replayer)
dashboard/            API(Spring Boot), Alert(FastAPI), DB 초기화·마이그레이션, Grafana, 조회 CLI
services/data/        PaySim 탐색·전처리, 거래 JSON 규격, Kafka 전송기
services/state/       Redis 계좌 이력과 초기값 적재
services/detector/    탐지 워커
ml/                   LightGBM 학습·평가·예측 코드 (모델 파일은 Git 제외)
infra/                공용 Python 이미지(Dockerfile) 등 인프라 보조 파일
scripts/              연결 점검(smoke) 등 실행 스크립트
tests/                Redis·워커 단위 테스트
docs/                 MySQL·Redis 안내 문서
```

## 협업 및 문서

- 데이터 파트: [PaySim 전처리와 전송기](services/data/README.md)
- 탐지 워커: [워커 실행·실패 처리](services/detector/README.md)
- Redis: [Redis 연결 안내](docs/redis-connection.md)
- MySQL: [MySQL 개발 환경 안내](docs/mysql-setup.md)

`feature/* → develop → main` 흐름과 PR 리뷰 규칙은 [CONTRIBUTING.md](CONTRIBUTING.md)를 따릅니다.
