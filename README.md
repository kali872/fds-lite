# FDS-Lite

실시간 결제 이상거래 탐지 시스템 — 오픈소스SW실습 팀 프로젝트.

현재는 **로컬 개발용 Kafka·Redis·MySQL·Grafana 실행 환경**만 준비돼 있습니다.
리플레이어·탐지 워커·조회 API·실제 탐지 대시보드·CI·Kubernetes는 아직 구현하지 않았습니다.

## 준비

- Git, Docker Engine/Desktop, Docker Compose v2 이상 (`docker compose` 명령)
- 스모크 검증 스크립트: Python 3.9 이상, 추가 패키지 불필요
- Windows는 WSL2의 Linux 터미널 사용을 권장합니다.
- 네 이미지 모두 Linux ARM64/AMD64 매니페스트를 확인했습니다. 현재 MySQL 구성의 실제 실행 결과는 [검증 기록](docs/mysql-transition.md#검증-결과)에 기록합니다.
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
기존 PostgreSQL 설정을 사용하던 팀원은 먼저 [MySQL 전환 안내](docs/mysql-transition.md)를 따릅니다.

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
아직 거래 테이블·탐지 지표가 없으므로 빈 대시보드가 정상입니다.

## 구성과 데이터 보존

- Kafka: 단일 노드 KRaft(별도 ZooKeeper 없음), 기본 파티션 4개, 복제 계수 1.
- Redis: 비밀번호 인증, AOF 저장. 실제 계좌 이력·중복 처리 로직은 아직 없습니다.
- MySQL 8.4.11: 앱 계정과 별도의 `grafana_reader` 읽기 전용 계정을 초기화합니다. root는 관리용입니다. `MYSQL_DATABASE`에는 영문·숫자·밑줄만 사용합니다.
- Grafana: MySQL 접속 설정은 파일로 프로비저닝하고 자체 설정은 볼륨에 보존합니다. 이전 FDS PostgreSQL 데이터 소스는 전환 시 제거됩니다.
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
- 이미지 다운로드에서 `unexpected EOF`가 발생하면 `docker compose --parallel 1 pull`로 재시도합니다. 이번 환경에서 사용한 동일 digest 캐시 대안은 [검증 기록](docs/compose-verification.md)에 정리했습니다.
- MySQL 초기 계정·비밀번호·DB명과 reader 초기화 스크립트는 **빈 mysql_data 볼륨을 처음 생성할 때만** 적용됩니다. 기존 볼륨에서 `.env`만 바꿔도 DB 계정은 변경되지 않습니다.
- `GRAFANA_DB_PASSWORD` 변경은 MySQL의 `grafana_reader` 비밀번호와 함께 변경해야 합니다.
- Grafana 관리자 비밀번호도 기존 내부 DB가 있으면 `.env` 변경만으로 재설정되지 않습니다. 기존 값으로 로그인하거나 공식 관리자 재설정 절차를 사용하세요.
- 초기 DB 생성이 중간에 실패하면 로그와 실제 계정 존재 여부를 먼저 확인합니다. 자동으로 데이터 볼륨을 지우지 마세요.
- `grafana_reader`에는 `MYSQL_DATABASE` 안의 현재·향후 테이블에 대한 SELECT만 부여합니다. 다른 DB는 별도 권한이 필요합니다.
- 이전 PostgreSQL 볼륨은 MySQL에서 읽을 수 없습니다. 그대로 보존되며 앱 데이터가 있으면 별도 이관이 필요합니다. 전환 안내를 확인하세요.

## 협업

C 역할의 Python Redis 연결·검사 방법은 [Redis 연결 안내](docs/redis-connection.md)를 참고하세요.

`feature/* → develop → main` 흐름과 PR 리뷰 규칙은 [CONTRIBUTING.md](CONTRIBUTING.md)를 따릅니다.
비공개 저장소의 현 계정에서는 브랜치 보호가 강제되지 않으므로 `main`/`develop`에 직접 push하지 않습니다.
