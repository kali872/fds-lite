# FDS-Lite

실시간 결제 이상거래 탐지 시스템 — 오픈소스SW실습 팀 프로젝트.

현재는 **로컬 개발용 Kafka·Redis·MySQL·Grafana 실행 환경과 Java 기반 거래 조회 CLI API**를 제공합니다.
리플레이어·탐지 워커·실제 탐지 대시보드·CI·Kubernetes는 아직 구현하지 않았습니다.

## 준비

- Git, Docker Engine/Desktop, Docker Compose v2 이상 (`docker compose` 명령)
- 스모크 검증 스크립트: Python 3.9 이상, 추가 패키지 불필요
- Windows는 WSL2의 Linux 터미널 사용을 권장합니다.
- Docker 이미지 버전과 실행 설정은 `compose.yaml`에 고정되어 있습니다.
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
기존 클론에서 MySQL 환경 변수가 빠졌다면 [MySQL 개발 환경 안내](docs/mysql-setup.md)를 확인합니다.

```bash
docker compose config --quiet
docker compose up --build
```

이 명령은 Kafka·Redis·MySQL·Grafana와 API를 함께 실행합니다. MySQL이 healthy 상태가 되면
API 메뉴가 터미널에 바로 표시됩니다. API 메뉴를 종료하고 전체 컨테이너도 종료하려면 `Ctrl+C`를 누릅니다.
Grafana는 별도 브라우저에서 `http://localhost:13000`으로 접속하면 됩니다.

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


## Java API

Java API는 `infra/API`의 Maven 프로젝트이며, 기존 CLI 검색 흐름을 유지하며 클래스 이름은 `API`입니다.
MySQL 앱 계정과 비밀번호는 기존 `.env`의 `MYSQL_USER` / `MYSQL_PASSWORD`를 Compose가
`DB_USER` / `DB_PASSWORD`로 전달하므로 별도의 API 비밀값은 추가하지 않습니다.

이제 API는 기본 Compose 서비스에 포함되어 있습니다. 저장소 루트에서 `docker compose up --build`를
실행하면 MySQL이 healthy 상태가 된 뒤 API 메뉴가 자동으로 터미널에 표시됩니다.
별도로 `docker compose --profile manual run --rm api`를 실행할 필요가 없습니다.

메뉴에서 다음 기능을 사용할 수 있습니다.

- `1`: `type` 값으로 거래 검색 (예: `PAYMENT`, `TRANSFER`, `CASH_OUT`)
- `2`: 규칙 위배 여부로 검색
  - `0`: 네 규칙 속성이 모두 `0`인 거래
  - `1`: 전액 이체 시도 (`isFullTransferAttempt = 1`)
  - `2`: 금액 급증 (`isAmountSurge = 1`)
  - `3`: 반복 거래 (`isRepeatedTransaction = 1`)
  - `4`: 고위험 유형 (`isHighRiskType = 1`)
- `3`: PaySim 샘플 데이터 실시간 입력
- `0`: 종료

PaySim 샘플 데이터는 `infra/API/data/paysim-part-1.txt`부터 `paysim-part-3.txt`까지
세 파일로 나뉘어 저장됩니다. 메뉴 `3`을 선택하면 파일 순서대로 한 행씩 MySQL에 입력하며,
기본 입력 간격은 1초입니다. 입력 간격에 `0`을 넣으면 지연 없이 입력합니다.

PaySim 텍스트 파일은 14개 필드 형식으로 저장되며, `isFlaggedFraud`는 원본에 없으므로 `0`으로
채웁니다. 네 가지 규칙 위배 플래그는 각 텍스트 파일에 저장된 값을 그대로 사용합니다.
같은 샘플 입력을 반복 실행하면 중복 행이 추가됩니다.

검색 결과는 `TradeData`의 15개 속성을 모두 출력합니다. 사용자 입력값은 PreparedStatement로 전달하며,
규칙 컬럼은 고정된 허용 목록에서 선택합니다. 샘플 입력 메뉴는 `INSERT`만 수행하며 기존 데이터를 수정하거나 삭제하지 않습니다.

Grafana 로그인은 `.env`의 `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`입니다.
`Connections → Data sources → FDS MySQL`이 자동 등록되며 읽기 전용 계정을 사용합니다.
Explore에서 해당 데이터 소스를 고르고 Code 모드로 `SELECT 1 AS infra_ready`를 실행할 수 있습니다.
`TradeData` 테이블은 생성되며, PaySim 샘플 입력 메뉴를 실행하기 전까지는 거래 데이터가 없을 수 있습니다.

## 구성과 데이터 보존

- Kafka: 단일 노드 KRaft(별도 ZooKeeper 없음), 기본 파티션 4개, 복제 계수 1.
- Redis: 비밀번호 인증, AOF 저장. 실제 계좌 이력·중복 처리 로직은 아직 없습니다.
- MySQL 8.4.11: 앱 계정과 별도의 `grafana_reader` 읽기 전용 계정을 초기화합니다. root는 관리용입니다. `MYSQL_DATABASE`에는 영문·숫자·밑줄만 사용합니다. 빈 데이터 볼륨 최초 생성 시 `TradeData` 테이블(거래 기본 11개 속성 + 규칙 위배 여부 4개 속성)도 자동 생성합니다.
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
docker compose up --build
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
도중 강제 종료하면 임시 Topic/키가 남을 수 있습니다. 검증한 항목·데이터 유지 결과는 [MySQL 개발 환경 안내](docs/mysql-setup.md)을 참고하세요.

## 문제 해결

- Docker socket/daemon 연결 오류: Docker Desktop 또는 Docker Engine을 먼저 실행합니다.
- 포트 충돌: `.env`의 해당 `*_HOST_PORT`를 바꾸고 `docker compose up --build`를 다시 실행합니다.
- 서비스가 unhealthy: `docker compose ps`와 `docker compose logs --tail=100 <서비스명>`으로 확인합니다. 로그 공유 전 비밀값을 지우세요.
- 이미지 다운로드에서 `unexpected EOF`가 발생하면 `docker compose --parallel 1 pull`로 재시도합니다. 이미지 다운로드가 반복해서 실패하면 네트워크 연결과 Docker 이미지 저장 공간을 확인합니다.
- MySQL 초기 계정·비밀번호·DB명, reader 계정 및 `TradeData` 테이블 생성 스크립트는 **빈 mysql_data 볼륨을 처음 생성할 때만** 적용됩니다. 기존 볼륨에서 `.env`만 바꿔도 DB 계정은 변경되지 않습니다.
- `GRAFANA_DB_PASSWORD` 변경은 MySQL의 `grafana_reader` 비밀번호와 함께 변경해야 합니다.
- Grafana 관리자 비밀번호도 기존 내부 DB가 있으면 `.env` 변경만으로 재설정되지 않습니다. 기존 값으로 로그인하거나 공식 관리자 재설정 절차를 사용하세요.
- 초기 DB 생성이 중간에 실패하면 로그와 실제 계정 존재 여부를 먼저 확인합니다. 자동으로 데이터 볼륨을 지우지 마세요.
- `grafana_reader`에는 `MYSQL_DATABASE` 안의 현재·향후 테이블에 대한 SELECT만 부여합니다. 다른 DB는 별도 권한이 필요합니다.
- DB 데이터와 계정은 `mysql_data` 볼륨에 저장됩니다. 볼륨 초기화 전에는 백업 여부와 삭제 대상을 확인하세요.

## 협업

C 역할의 Python Redis 연결·검사 방법은 [Redis 연결 안내](docs/redis-connection.md)를 참고하세요.

`feature/* → develop → main` 흐름과 PR 리뷰 규칙은 [CONTRIBUTING.md](CONTRIBUTING.md)를 따릅니다.
비공개 저장소의 현 계정에서는 브랜치 보호가 강제되지 않으므로 `main`/`develop`에 직접 push하지 않습니다.


## API 별도 실행

인프라 서비스는 기본 실행 명령으로 시작합니다. API는 기본 실행에 포함되지 않으며, 필요할 때 별도 터미널에서 실행합니다.

```bash
docker compose up -d --build
docker compose --profile manual run --rm api
```

API 메뉴에서 `3`을 선택하면 `infra/API/data`의 PaySim 샘플 파일 3개를 순서대로 입력합니다. 각 텍스트 파일은 15개 필드를 포함해야 하며, 파일의 각 행은 `TradeData`의 열 순서와 일치해야 합니다.


### PaySim 임시 데이터 단계별 입력

API 메뉴 `3`을 선택할 때마다 세 텍스트 파일 중 **다음 파일 하나만** 지연 없이 MySQL에 입력합니다.
처음에는 `0/3개 입력`이며, 첫 번째 입력 후 `1/3개 입력`, 두 번째 후 `2/3개 입력`,
세 번째 후 `3/3개 입력`으로 표시됩니다. 세 파일 입력 후에는 중복 입력하지 않습니다.
진행 상태는 MySQL의 `ApiSampleImportProgress` 테이블에 저장되므로 API 컨테이너를
종료하고 다시 실행해도 유지됩니다. 파일 단위 트랜잭션으로 처리하여 실패하면
해당 파일의 데이터와 진행 상태를 함께 롤백합니다.

Grafana 대시보드 구성용 SQL:
전체 거래 건수
SELECT
    COUNT(*) AS total_transactions
FROM TradeData;

유형별 거래 건수
SELECT
    '전액 이체 시도' AS rule_name,
    SUM(isFullTransferAttempt) AS violation_count
FROM TradeData

UNION ALL

SELECT
    '금액 급증',
    SUM(isAmountSurge)
FROM TradeData

UNION ALL

SELECT
    '반복 거래',
    SUM(isRepeatedTransaction)
FROM TradeData

UNION ALL

SELECT
    '고위험 유형',
    SUM(isHighRiskType)
FROM TradeData;