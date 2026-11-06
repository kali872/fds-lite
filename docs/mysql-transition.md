# PostgreSQL → MySQL 전환

저장소를 다시 만들 필요가 없습니다. 기존 Git·PR 기록을 유지하고 DB 실행 환경을 교체합니다.
현재 develop에는 거래 테이블·DB 앱 코드가 없어 스키마 이관은 포함하지 않습니다.
로컬에서 따로 만든 테이블·데이터가 있다면 MySQL로 자동 복사되지 않습니다.

## 바뀐 연결 정보

| 항목 | 현재 설정 |
|---|---|
| 이미지 | MySQL 8.4.11, multi-platform digest 고정 |
| 앱 DB / 계정 기본값 | fds_lite / fds |
| PC·Workbench 접속 | 127.0.0.1:13306 |
| Compose 내부 접속 | mysql:3306 |
| 앱 비밀번호 | .env의 MYSQL_PASSWORD |
| 관리용 root 비밀번호 | .env의 MYSQL_ROOT_PASSWORD (앱에 사용하지 않음) |
| Grafana | FDS MySQL / grafana_reader / SELECT 전용 |
| 새 DB 볼륨 | fds-lite_mysql_data |

서버 문자셋은 utf8mb4(한글·이모지 지원), 기본 시간대는 UTC(+00:00)로 고정합니다.
버전은 로컬 캐시에 있는 공식 8.4.11의 서버 버전·멀티플랫폼 digest를 확인해 선택했습니다.
8.4.13도 확인했지만 다운로드 지연으로 선택하지 않았습니다. 최신 패치 검증을 완료했다는 의미는 아니며 버전 갱신 시 재검증합니다.

DB 담당자는 이후 테이블·앱 드라이버·SQL을 MySQL에 맞게 구현하면 됩니다.
Redis·Kafka의 데이터 형식이나 거래 JSON을 이번 전환 때문에 바꿀 필요는 없습니다.

## 이미 클론한 팀원

먼저 작업 내용을 커밋하는 등 보존하고, 전환 PR이 병합되면 최신 develop을 받습니다.
PR 검토 중에는 feature/mysql-infra에서 새 구성을 확인할 수 있습니다.

```bash
git fetch origin
git switch develop
git pull --ff-only origin develop
python3 scripts/prepare_mysql_env.py
docker compose config --quiet
docker compose up -d --wait --wait-timeout 240
python3 scripts/smoke.py
```

prepare_mysql_env.py는 기존 .env에 없는 MYSQL_* 항목만 추가합니다.
앱·root 비밀번호는 서로 다른 임의 값이며 화면에 출력하지 않습니다.
기존 Redis·Grafana·PostgreSQL 비밀값을 덮어쓰지 않습니다. .env는 Git에 올리지 않습니다.
이미 MYSQL_* 설정이 있으면 보존합니다. 처음 클론한 사람은 README의 .env.example 설정을 따릅니다.

예전 PostgreSQL 컨테이너가 실행 중이면 이전 브랜치·설정에서 그 서비스만 중지하거나,
해당 컨테이너 이름을 확인하고 Docker Desktop에서 중지합니다. 이전 컨테이너·볼륨을 자동 삭제하지 않습니다.
Compose에서 이전 서비스에 대한 orphan 경고가 나올 수 있습니다. 전체 볼륨 삭제로 해결하지 마세요.

## 데이터 보존과 주의점

- 새 mysql_data 볼륨은 기존 postgres_data와 완전히 별개입니다. 기존 PostgreSQL 볼륨을 삭제하거나 MySQL에 연결하지 않습니다.
- Kafka·Redis·Grafana의 기존 named volume은 재사용합니다.
- Grafana 안에 남아 있던 FDS PostgreSQL 연결은 FDS MySQL로 교체합니다. 이전 데이터 소스를 참조하는 별도 대시보드가 있다면 UID도 수정해야 합니다.
- 초기화 스크립트는 빈 MySQL 볼륨에서만 실행됩니다. 기존 볼륨의 계정 비밀번호는 .env만 바꿔서는 변경되지 않습니다.
- MySQL 계정은 앱 / root / Grafana 조회 계정을 분리합니다. reader에는 대상 DB의 SELECT만 부여합니다.
- 초기화 셸 파일은 래퍼가 컨테이너 안으로 복사하고 0644로 설정합니다. Docker Desktop bind mount의 실행 권한 오인 문제를 피하고 공식 entrypoint가 source하도록 합니다. .gitattributes에서 LF도 지정합니다.
- 이 전환은 로컬 개발 환경용이며 DB 스키마 설계나 PostgreSQL 데이터 자동 이관 작업이 아닙니다.

## 검증 결과

2026-11-06, macOS ARM64 / Docker Desktop Linux aarch64에서 검증했습니다.

| 검사 | 결과 |
|---|---|
| ARM64·AMD64 이미지 매니페스트 / 로컬 서버 버전 | 확인: 공식 MySQL 8.4.11 |
| Compose 설정, Python·Bash 문법, git diff --check | 통과 |
| 최종 통합 smoke 검사 | 통과: MySQL 인증, Redis SET/GET, Kafka 4파티션 송수신, Grafana HTTP·MySQL 연결 |
| 기존 .env 보존 / 중복 실행 / 별도 비밀번호 / 0600 권한 | 통과 |
| 빈 독립 테스트 볼륨에서 자동 초기화·reader 인증 | 통과 |
| 앱 계정 CREATE·INSERT / reader SELECT | 통과 |
| 한글·이모지 저장·조회 | 통과 |
| reader INSERT 거부 | 통과: MySQL 오류 1142 |
| 기존 Grafana 볼륨의 데이터 소스 교체 | 통과: fds-mysql 등록, fds-postgres 제거 |
| MySQL 컨테이너 재생성 후 데이터·reader 권한 유지 | 통과 |
| 재생성 후 Grafana 실제 DB 재접속 | 통과 |
| 기존 PostgreSQL 볼륨 | 삭제하지 않고 보존 확인 |
| AMD64 실제 실행 / 다른 팀원 PC / 보안 스캔 | 미확인 |

검사 중 Docker Desktop bind mount가 초기화 셸을 실행 파일로 인식하여 permission denied가 발생했습니다.
래퍼에서 컨테이너 파일시스템으로 복사하고 0644를 명시하도록 수정했습니다.
이미 생성된 개발 DB에는 reader 초기화만 재적용했고, 별도의 빈 볼륨에서도 자동 생성을 검증했습니다.
고유한 검증 테이블은 생성 후 삭제했고, 별도 테스트 프로젝트의 임시 자원만 정리했습니다.
기존 Kafka·Redis·Grafana·PostgreSQL 볼륨은 삭제하지 않았습니다.

초기화가 중단되어 reader만 누락된 경우, 실제 root 비밀번호가 .env와 일치하는지 확인한 후 다음처럼 해당 계정 초기화만 재적용할 수 있습니다.

```bash
docker compose exec -T mysql bash -ec 'docker_process_sql() { MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot --database="$MYSQL_DATABASE"; }; source /docker-entrypoint-initdb.d/01-grafana-reader.sh'
```

이 명령은 grafana_reader 비밀번호를 GRAFANA_DB_PASSWORD에 맞추므로 변경 목적을 확인한 뒤 실행합니다. 앱 테이블은 수정하지 않습니다.

## 공식 참고

- [MySQL 공식 이미지: 환경 변수·초기화·볼륨](https://hub.docker.com/_/mysql)
- [Grafana MySQL 데이터 소스와 읽기 전용 권한](https://grafana.com/docs/grafana/latest/datasources/mysql/configure/)
