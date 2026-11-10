# FDS-Lite

실시간 결제 이상거래 탐지 시스템 — 오픈소스SW실습 팀 프로젝트.

**모델 단일 판정**: CSV 전송 → Kafka → LightGBM 워커 → MySQL 결과·이력 저장 → Grafana.
Redis 이력 캐시·중복/장애 복구·Discord outbox·Actions Workflow 5개를 포함합니다.
규칙 기반 사기 판정은 없습니다. 상세 처리 보장은 [구조 설명](docs/architecture.md)을 참고하세요.

## 전체 앱 빠른 실행: 명시적인 합성 데모

아래는 PaySim이 없어도 소프트웨어 연결을 확인하는 **가상 데이터 데모**입니다.
실제 금융 탐지 성능이나 PaySim 성능으로 해석하지 않습니다. 학습 결과에도 synthetic_demo_only가 기록됩니다.
처음 클론하면 아래의 준비 절대로 .env를 만든 뒤 실행합니다. 기존 .env는 덮어쓰지 않습니다.
모델 학습 명령은 이 프로젝트의 /models/current를 갱신하므로 실제 모델 프로젝트와 데모를 분리하세요.
데모에서는 .env의 FDS_MODEL_DIR=/models/current를 사용합니다.

```bash
docker compose build app
docker compose up -d --wait --wait-timeout 240 kafka redis mysql grafana
docker compose run --rm app python -m fds.manage init-db
docker compose run --rm app python -m fds.demo_data
docker compose run --rm app python -m fds.train /data/demo.csv --synthetic-demo
docker compose --profile runtime up -d worker notifier
docker compose run --rm app python -m fds.replay /data/demo.csv --limit 500 --rate 100 --namespace demo-v2
docker compose run --rm app python -m fds.manage stats
docker compose run --rm app python -m fds.manage results --limit 5
```

Grafana `http://localhost:13000/d/fds-overview`에 .env의 관리자 계정으로 로그인합니다.
처리 수·모델 REVIEW·PASS·계좌 수·최근 결과가 5초마다 갱신됩니다. PC 공개 포트는 .env로 바꿀 수 있습니다.
통계 명령은 워커가 비동기로 처리 중일 수 있으므로 완료될 때 다시 확인합니다.
같은 파일을 다시 보내면 동일 거래 ID를 사용하여 결과·이력·outbox를 중복 추가하지 않습니다.
동일 계좌에 더 과거 step의 새 거래를 보내면 자동으로 과거를 수정하지 않고 거부 기록에 남깁니다.

Discord는 기본 비활성화입니다. .env의 DISCORD_WEBHOOK_URL을 설정하고 notifier를 재생성하면
대기 outbox도 전송되므로 프로젝트를 구분하세요. 재시도는 지원하지만 외부 알림 exactly-once는 보장하지 않습니다.

## 실제 PaySim 학습·재생

원본은 [PaySim 제작자가 연결하는 배포본](https://github.com/EdgarLopezPhD/PaySim)에서 받습니다.
CSV를 로컬 data/PaySim.csv로 준비하고 아래 명령을 실행합니다. 데이터는 Git에 올리지 않습니다.
필수 컬럼은 step, type, amount, nameOrig, nameDest, oldbalanceOrg, isFraud입니다.
공개 다운로드가 가능한 환경에서는 `python3 scripts/fetch_paysim.py`로 공식 배포본을 받을 수 있습니다.

```bash
docker compose run --rm -v "$PWD/data:/input:ro" app \
  python -m fds.train /input/PaySim.csv --rows 500000 --output /models/paysim-v1
```

학습 성공 후 .env에 `FDS_MODEL_DIR=/models/paysim-v1`을 지정하고 재생성합니다.
실행 중인 모델 디렉터리에 덮어쓰는 대신 버전별 디렉터리를 사용합니다.

```bash
docker compose --profile runtime up -d --force-recreate worker notifier
docker compose run --rm -v "$PWD/data:/input:ro" app \
  python -m fds.replay /input/PaySim.csv --limit 500 --rate 100
```

첫 N행의 step 구간을 약 60/20/20으로 나누며 같은 step은 분리하지 않습니다.
모든 구간에 정상·사기 사례가 있어야 학습합니다. 부족하면 rows를 늘립니다.
정답·거래 후 잔액은 입력에서 제외합니다. 현재 입력은 금액·종류·이전 이력 건수·금액 합계·거래 직전 송신 잔액·금액/잔액 비율·잔액 소진 특징입니다.
원본의 지수 표기 금액(예: 1.0E7)은 손실 없이 일반 소수 문자열로 정규화합니다.
모델·전처리 계약·검증에서 정한 임계값·최종 평가 결과는 model_data 볼륨의 current/에 저장합니다.
학습 시 과거 이력으로 warm-up한 최종 평가와, 빈 상태의 온라인 재생을 구분합니다.
위 500건 재생은 연결 시연이며 학습에서 보지 않은 거래에 대한 성능 검증을 대신하지 않습니다.

## Java 거래 조회 CLI

Java CLI는 별도 터미널에서 실행합니다.

```bash
docker compose up -d --wait mysql
docker compose --profile manual run --rm --build api
```

메뉴 `1`은 거래 유형으로, `2`는 규칙 플래그로 검색합니다. 메뉴 `3`은 번들 샘플 파일을 한 번에 하나씩 MySQL에 넣습니다. 진행 상태를 DB에 저장하므로 CLI를 다시 실행해도 다음 파일부터 입력합니다.

이 CLI의 샘플은 MySQL `TradeData`로 직접 들어갑니다. 위 LightGBM 데모는 Kafka를 통해 별도의 탐지 결과 테이블과 Grafana 대시보드에 기록합니다. 기존 MySQL 볼륨에서 `TradeData`가 없으면 [테이블 추가 절차](docs/mysql-setup.md#기존-볼륨에-tradedata-추가)를 따릅니다.

## 검사·워커 확장

```bash
python3 -m unittest discover -s tests -v
docker compose run --rm app python -m fds.integration
python3 scripts/smoke.py
docker compose --profile runtime up -d --scale worker=4 worker
```

통합 검사는 고유 Topic·ID로 별도 워커를 실행하고 테스트 자원만 정리합니다.
중복·ID 충돌·DB rollback·DB commit 직후 Redis 실패·캐시 유실·워커 재시작·offset·로컬 mock 알림을 확인합니다.
외부 Discord 메시지는 보내지 않습니다. 모델이 먼저 준비돼 있어야 합니다.
Actions는 코드 검사 / 단위 기능 / 계약 / 이미지 빌드 / 실제 서비스 통합의 5개 Workflow입니다.

1·2·4 워커 비교는 프로젝트 패키지를 설치한 Python에서 실행합니다.
호스트용 KAFKA_BOOTSTRAP_SERVERS·MYSQL/REDIS 포트와 MODEL_DIR을 환경 변수 또는 .env로 맞춥니다.

```bash
python3 scripts/benchmark.py data/demo.csv --rows 500
```

같은 입력을 새 계좌 namespace로 실행하고 local-results/에 결과를 남깁니다.
재분배·시작 오버헤드를 포함하며 끝나면 워커를 1개로 복원합니다. 정상 상태의 최대 처리량 측정은 아닙니다.

이하 내용은 공통 인프라 준비·보존·문제 해결 안내입니다.

## 준비

- Git, Docker Engine/Desktop, Docker Compose v2 이상 (`docker compose` 명령)
- 스모크 검증 스크립트: Python 3.9 이상, 추가 패키지 불필요
- Windows는 WSL2의 Linux 터미널 사용을 권장합니다.
- 공통 인프라 이미지의 실행 설정은 `compose.yaml`에서 확인할 수 있습니다.
- 최초 실행에는 이미지 다운로드를 위한 인터넷 연결이 필요합니다.
- Docker가 실행 중이어야 합니다. 메모리가 부족하면 Docker 메모리 할당을 확인하세요.

## 시작

```bash
git clone https://github.com/kali872/fds-lite.git
cd fds-lite
git switch develop
cp .env.example .env
```

`.env`의 다섯 예시 비밀번호를 각자 다른 값으로 변경하세요. MySQL 앱 계정과 root 비밀번호도 다르게 설정합니다. Git에는 `.env.example`만 공유합니다.
이미 `.env`가 있으면 복사 명령으로 덮어쓰지 마세요. 아래 명령은 저장소 루트에서 실행합니다.
기존 클론에서 MySQL 환경 변수가 빠졌다면 [MySQL 개발 환경 안내](docs/mysql-setup.md)를 따릅니다.

```bash
docker compose config --quiet
docker compose up -d --wait --wait-timeout 180
docker compose ps
python3 scripts/smoke.py
```

Python 실행 명령이 `python`인 환경은 마지막 명령에서 `python3` 대신 `python`을 사용합니다.
첫 다운로드가 끝난 뒤 서비스 기동을 기다립니다. 실패하면 아래의 문제 해결 절을 확인하세요.

## 접속 정보

| 서비스 | 내 PC에서 접근 | Compose 안에서 접근 |
|---|---|---|
| Kafka | `localhost:19092` | `kafka:9092` |
| Redis | `localhost:16379` | `redis:6379` |
| MySQL | `localhost:13306` | `mysql:3306` |
| Grafana | <http://localhost:13000> | `grafana:3000` |

호스트 포트는 `.env`에서 바꿀 수 있습니다. 컨테이너 내부 포트는 바꾸지 않습니다.
컨테이너 간 접속에 `localhost`를 쓰면 해당 컨테이너 자신을 가리키므로 서비스 이름을 사용하세요.
Kafka는 내부·호스트용 advertised listener를 별도로 설정했습니다.

Grafana 로그인은 `.env`의 `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`입니다.
`Connections → Data sources → FDS MySQL`이 자동 등록되며 읽기 전용 계정을 사용합니다.
Explore에서 해당 데이터 소스를 고르고 Code 모드로 `SELECT 1 AS infra_ready`를 실행할 수 있습니다.
모델 워커가 거래를 처리한 뒤 FDS 대시보드에 탐지 결과가 표시됩니다.

## 구성과 데이터 보존

- Kafka: 단일 노드 KRaft(별도 ZooKeeper 없음), 기본 파티션 4개, 복제 계수 1.
- Redis: 비밀번호 인증, AOF 저장. 실제 계좌 이력·중복 처리 로직은 아직 없습니다.
- MySQL 8.4.11: 앱 계정과 별도의 `grafana_reader` 읽기 전용 계정을 초기화합니다. root는 관리용입니다. `MYSQL_DATABASE`에는 영문·숫자·밑줄만 사용합니다.
- Grafana: MySQL 접속 설정은 파일로 프로비저닝하고 자체 설정은 볼륨에 보존합니다.
- 이미지 버전과 멀티플랫폼 digest를 고정했습니다. 최신 보안 패치 여부를 보증하는 설정은 아니며 버전 변경 시 재검증합니다.
- 포트는 모두 `127.0.0.1`에만 공개합니다. Kafka는 개발용 비인증 PLAINTEXT입니다. 공개 서버에 그대로 배포하지 마세요.

| Named volume | 보존 데이터 |
|---|---|
| `kafka_data` | Kafka 로그와 KRaft 메타데이터 |
| `redis_data` | Redis AOF |
| `mysql_data` | MySQL 데이터 (`/var/lib/mysql`) |
| `grafana_data` | Grafana 내부 DB·사용자 설정 |

볼륨의 실제 이름에는 Compose 프로젝트 이름(`fds-lite`)이 붙습니다.
아래 종료 명령은 볼륨을 삭제하지 않습니다.

```bash
docker compose stop
docker compose start
# 컨테이너·네트워크를 재생성하되 데이터 보존
docker compose down
docker compose up -d --wait --wait-timeout 180
```

`docker compose down -v` 또는 Docker의 볼륨 삭제 기능은 데이터를 지웁니다.
초기화가 필요하더라도 먼저 백업·삭제 대상을 확인하세요. 기본 실행 절차에는 볼륨 삭제를 넣지 않습니다.

## 검증

```bash
python3 scripts/smoke.py
```

이 스크립트는 MySQL 앱 계정 인증 쿼리, Redis SET/GET, Kafka 4파티션 임시 Topic의 송수신,
Grafana HTTP와 Grafana→MySQL 실제 연결을 검사합니다.
고유한 테스트 Topic·Redis 키만 만들고 정리하며, 앱 테이블 생성이나 컨테이너 종료·볼륨 삭제는 하지 않습니다.
도중 강제 종료하면 임시 Topic/키가 남을 수 있습니다. 검증한 항목·데이터 유지 결과는 [MySQL 검증 기록](docs/mysql-transition.md#검증-결과)을 참고하세요.

## 문제 해결

- Docker socket/daemon 연결 오류: Docker Desktop 또는 Docker Engine을 먼저 실행합니다.
- 포트 충돌: `.env`의 해당 `*_HOST_PORT`를 바꾸고 `docker compose up -d --wait`를 다시 실행합니다.
- 서비스가 unhealthy: `docker compose ps`와 `docker compose logs --tail=100 <서비스명>`으로 확인합니다. 로그 공유 전 비밀값을 지우세요.
- 이미지 다운로드에서 `unexpected EOF`가 발생하면 `docker compose --parallel 1 pull`로 재시도합니다.
- MySQL 초기 계정·비밀번호·DB명과 reader 초기화 스크립트는 **빈 mysql_data 볼륨을 처음 생성할 때만** 적용됩니다. 기존 볼륨에서 `.env`만 바꿔도 DB 계정은 변경되지 않습니다.
- `GRAFANA_DB_PASSWORD` 변경은 MySQL의 `grafana_reader` 비밀번호와 함께 변경해야 합니다.
- Grafana 관리자 비밀번호도 기존 내부 DB가 있으면 `.env` 변경만으로 재설정되지 않습니다. 기존 값으로 로그인하거나 공식 관리자 재설정 절차를 사용하세요.
- 초기 DB 생성이 중간에 실패하면 로그와 실제 계정 존재 여부를 먼저 확인합니다. 자동으로 데이터 볼륨을 지우지 마세요.
- `grafana_reader`에는 `MYSQL_DATABASE` 안의 현재·향후 테이블에 대한 SELECT만 부여합니다. 다른 DB는 별도 권한이 필요합니다.
- 이전 PostgreSQL 볼륨은 MySQL에서 읽을 수 없습니다. 그대로 보존되며 앱 데이터가 있으면 별도 이관이 필요합니다.

## 협업

`feature/* → develop → main` 흐름과 PR 리뷰 규칙은 [CONTRIBUTING.md](CONTRIBUTING.md)를 따릅니다.
비공개 저장소의 현 계정에서는 브랜치 보호가 강제되지 않으므로 `main`/`develop`에 직접 push하지 않습니다.
