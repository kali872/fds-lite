# MySQL 개발 환경

현재 로컬 개발 환경은 Kafka·Redis·MySQL·Dashboard API·Grafana로 구성됩니다. MySQL은 거래 정보와 모델 탐지 결과를 저장하며, Grafana는 읽기 전용 계정으로 이를 조회합니다.

## 연결 정보

| 항목 | 설정 |
|---|---|
| MySQL 이미지 | 8.4.11 |
| 기본 DB / 앱 계정 | `fds_lite` / `fds` |
| PC에서 접속 | `127.0.0.1:13306` |
| Compose 내부 접속 | `mysql:3306` |
| Grafana 데이터 소스 | `FDS MySQL` |
| Grafana 조회 계정 | `grafana_reader` (SELECT 전용) |

서버 문자셋은 `utf8mb4`, 기본 시간대는 UTC(+00:00)입니다. 포트와 계정 값은 저장소 루트의 `.env`에서 변경할 수 있습니다.

## 실행

이미 `.env` 파일이 있다면 덮어쓰지 말고 누락된 MySQL 환경 변수만 추가합니다.

```bash
python3 scripts/prepare_mysql_env.py
docker compose config --quiet
docker compose --profile manual up --build
```

처음 실행하는 경우 README의 `.env.example` 복사 절차를 따릅니다. `.env`는 Git에 올리지 않습니다.

## 계정 및 초기화

- `MYSQL_USER`는 API 접속용입니다.
- `MYSQL_ROOT_PASSWORD`는 DB 관리용이며 API에서 사용하지 않습니다.
- `grafana_reader`는 `MYSQL_DATABASE`의 데이터 조회 권한만 가집니다.
- MySQL 초기화 스크립트는 비어 있는 `mysql_data` 볼륨이 처음 생성될 때 실행됩니다.
- 기존 볼륨에서는 `.env`의 비밀번호를 바꾸는 것만으로 DB 계정 비밀번호가 바뀌지 않습니다.
- API는 시작할 때 `schema.sql`을 실행해 `DetectionData`, `TransactionData` 테이블을 `CREATE TABLE IF NOT EXISTS` 방식으로 준비합니다. 따라서 기존 MySQL 데이터 볼륨도 그대로 사용할 수 있습니다.

## 테이블

- `DetectionData`: `tx_id`, `risk_score`, `threshold`, `is_suspicious`, `model_version`, `processed_at`
- `TransactionData`: `tx_id`, `step`, `nameOrig`, `type`, `amount`, `oldbalanceOrg`, `amount_ratio`, `orig_tx_count`, `orig_avg_amount`

API는 두 객체의 `tx_id`가 일치하는지 확인한 뒤 두 테이블에 하나의 트랜잭션으로 저장합니다. 기존 `TradeData` 테이블은 새 Dashboard API 및 대시보드의 조회 대상이 아닙니다.

## 데이터 보존

Compose의 `down`은 컨테이너와 네트워크를 제거하지만 named volume은 보존합니다.

```bash
docker compose --profile manual down
docker compose --profile manual up --build
```

`docker compose down -v`는 데이터 볼륨을 삭제하므로 사용 전에 반드시 삭제 대상을 확인합니다.

## Grafana

브라우저에서 `http://localhost:13000`으로 접속하고 `.env`의 `GRAFANA_ADMIN_USER` 및 `GRAFANA_ADMIN_PASSWORD`로 로그인합니다. `Connections → Data sources`에서 `FDS MySQL`을 선택할 수 있습니다.

Explore에서 다음 쿼리로 테이블을 확인할 수 있습니다.

```sql
SELECT COUNT(*) AS transaction_rows FROM TransactionData;
SELECT COUNT(*) AS detection_rows FROM DetectionData;
```

## 기본 인프라 연결 검사

```bash
python3 scripts/smoke.py
```

스모크 검사는 MySQL 인증 쿼리, Redis SET/GET, Kafka 임시 Topic 송수신, Grafana HTTP 및 Grafana의 MySQL 연결을 확인합니다. API 데이터 저장·조회는 별도의 API 요청으로 확인해야 합니다.
