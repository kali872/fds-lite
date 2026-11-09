# MySQL 개발 환경

현재 develop 브랜치의 로컬 개발 환경은 Kafka·Redis·MySQL·Grafana로 구성됩니다.
`TradeData` 거래 테이블은 MySQL 최초 초기화 시 생성됩니다. Java 조회 API와 거래 데이터 적재 기능은 별도 작업으로 추가합니다.

## 연결 정보

| 항목 | 설정 |
|---|---|
| MySQL 이미지 | 8.4.11 |
| 기본 DB / 앱 계정 | `fds_lite` / `fds` |
| PC에서 접속 | `127.0.0.1:13306` |
| Compose 내부 접속 | `mysql:3306` |
| Grafana 데이터 소스 | `FDS MySQL` |
| Grafana 조회 계정 | `grafana_reader` (SELECT 전용) |

서버 문자셋은 `utf8mb4`, 기본 시간대는 UTC(+00:00)입니다.
포트와 계정 값은 저장소 루트의 `.env`에서 변경할 수 있습니다.

## 기존 클론에서 준비

이미 `.env` 파일이 있다면 덮어쓰지 말고, 누락된 MySQL 환경 변수만 추가합니다.

```bash
python3 scripts/prepare_mysql_env.py
docker compose config --quiet
docker compose up --build
```

처음 실행하는 경우에는 README의 `.env.example` 복사 절차를 따릅니다.
`.env`는 Git에 올리지 않습니다.

## 계정 및 초기화

- `MYSQL_USER`는 애플리케이션 접속용입니다.
- `MYSQL_ROOT_PASSWORD`는 DB 관리용이며 애플리케이션에서 사용하지 않습니다.
- `grafana_reader`는 `MYSQL_DATABASE`의 데이터 조회 권한만 가집니다.
- 계정 초기화 스크립트는 비어 있는 `mysql_data` 볼륨이 처음 생성될 때 실행됩니다.
- 기존 볼륨에서는 `.env`의 비밀번호를 바꾸는 것만으로 DB 계정 비밀번호가 바뀌지 않습니다.

## 데이터 보존

Compose의 `down`은 컨테이너와 네트워크를 제거하지만 named volume은 보존합니다.

```bash
docker compose down
docker compose up --build
```

`docker compose down -v`는 데이터 볼륨을 삭제하므로 사용 전에 반드시 삭제 대상을 확인합니다.

## Grafana

브라우저에서 `http://localhost:13000`으로 접속하고 `.env`의 `GRAFANA_ADMIN_USER` 및
`GRAFANA_ADMIN_PASSWORD`로 로그인합니다. `Connections → Data sources`에서
`FDS MySQL`을 선택할 수 있습니다.

테이블 생성 및 연결은 Explore에서 다음 쿼리로 확인할 수 있습니다.

```sql
SELECT COUNT(*) AS trade_rows FROM TradeData;
```

## 검증

```bash
python3 scripts/smoke.py
```

스모크 검사는 MySQL 인증 쿼리, Redis SET/GET, Kafka 임시 Topic 송수신,
Grafana HTTP 및 Grafana의 MySQL 연결을 확인합니다. 거래 테이블이나 애플리케이션 데이터는 생성하지 않습니다.


## Java 거래 조회 API

`infra/API`에 Java 17 + Maven 기반 `API` 클래스가 있습니다. MySQL 앱 계정 정보를
Compose가 기존 `MYSQL_USER` / `MYSQL_PASSWORD` 환경 변수에서 전달합니다.

`docker compose up --build`를 실행하면 MySQL이 healthy 상태가 된 뒤 API가 자동으로 시작되어
터미널에 메뉴를 표시합니다. API만 별도로 실행할 필요가 없습니다.

검색은 거래 유형 또는 네 가지 규칙 위배 플래그로 수행합니다.
규칙 번호 `0`은 네 플래그가 모두 0인 거래이며 `1`부터 `4`는 각각 개별 규칙 위배 거래입니다.


PaySim 샘플 입력 파일은 `infra/API/data/`에 3개로 나뉘어 저장되어 있습니다.
API 메뉴에서 `3`을 선택하면 파일 순서대로 한 행씩 입력합니다. 기본 간격은 1초이며
`0`을 입력하면 지연 없이 입력합니다. PaySim 텍스트 파일은 10개 필드(원본 PaySim) 또는 14개 필드(규칙 속성 포함) 형식입니다. 원본에 없는 `isFlaggedFraud`는 0으로 저장하며,
네 규칙 위배 플래그는 각 텍스트 파일의 값을 그대로 저장합니다.
