# Compose 검증 기록 (PostgreSQL 사용 당시)

> 아래 기록은 2026-11-02 PostgreSQL 구성의 과거 검증입니다. 현재 MySQL 구성의 실행 방법·검증 결과는 [MySQL 전환 안내](mysql-transition.md)를 확인하세요. 아래 PostgreSQL 명령은 현재 구성에 적용하지 않습니다.

## 확인 환경

- 작성일: 2026-11-02
- 호스트: macOS ARM64, Docker Desktop의 Linux aarch64 엔진
- Docker CLI 29.8.1, Compose 5.5.1
- Docker 엔진 시작과 연결 확인 완료
- 이미지의 Linux ARM64·AMD64 매니페스트 확인 완료

## 현재 결과

| 항목 | 결과 |
|---|---|
| `docker compose config --quiet` | 통과 |
| `python3 -m py_compile scripts/smoke.py` | 통과 |
| 빈 볼륨의 초기화 SQL 및 grafana_reader 자동 생성 | 통과: 별도 테스트 프로젝트에서 최초 기동·계정 로그인 확인 |
| `.env` Git 제외 확인 | 통과 |
| `git diff --check` | 통과 |
| 네 컨테이너 healthy | 통과: Kafka·Redis·PostgreSQL·Grafana 모두 healthy |
| Kafka·Redis·PostgreSQL 실제 동작 | 통과: 4파티션 임시 Topic 송수신, 인증 SET/GET, DB 인증 쿼리 |
| Grafana→PostgreSQL 연결 | 통과: 데이터 소스 health API에서 실제 DB 연결 확인 |
| 컨테이너 재생성 후 DB 데이터 유지 | 통과: down 후 up, infra_volume_probe의 표식 유지 확인 |
| 재생성 후 스모크 재실행 | 통과 |
| 읽기 전용 계정의 앱 소유 테이블 조회 | 통과: grafana_reader로 표식 조회 확인 |
| 다른 팀원 PC 실행 | 미확인 |

정적 설정 검증 통과는 실제 서비스 기동·연결 성공을 의미하지 않습니다.
이미지 버전·멀티플랫폼 digest를 고정했지만 AMD64 실제 실행과 보안 스캔을 완료한 것은 아닙니다.

## 재실행 방법

저장소 루트에서, `.env`를 준비한 상태로 실행합니다.

```bash
docker compose up -d --wait --wait-timeout 180
docker compose ps
python3 scripts/smoke.py
```

스모크는 임시 Kafka Topic·Redis 키를 생성·삭제합니다. 데이터 볼륨은 삭제하지 않고 컨테이너도 재시작하지 않습니다.
다른 환경에서 실행할 때는 위 표에 실행 환경과 결과를 추가합니다. 실행하지 않은 항목은 미확인으로 남깁니다.

## 이번 실행에서 수정한 사항

- Docker Hub 이미지 다운로드가 `unexpected EOF`로 중단됐습니다. `mirror.gcr.io`에서 같은 멀티플랫폼 digest의 이미지를 받아 캐시한 뒤 원래 Compose 이미지 참조로 정상 실행했습니다. 이미지 내용·Compose의 공식 이미지 참조·Docker 전역 설정은 변경하지 않았습니다.
- PostgreSQL의 bind mount 셸 초기화 실행에서 `bad interpreter: Permission denied`가 발생했습니다. 실행 파일 권한에 의존하지 않는 `.sql` 초기화와 psql의 환경 변수 읽기로 변경했습니다.
- 이미 생성된 개발 DB는 지우지 않고 수정 SQL을 재적용했습니다. 이후 별도의 빈 테스트 볼륨에서도 자동 초기화·grafana_reader 로그인을 검증했고, 임시 테스트 컨테이너·네트워크·볼륨만 정리했습니다.
- 실제 fds-lite 서비스와 네 named volume은 유지합니다. DB의 infra_volume_probe 한 행은 인프라 보존 검증용이며 금융 거래 데이터가 아닙니다.

## PostgreSQL 볼륨 유지 확인

아래는 이 프로젝트의 개발 DB에 검증 전용 테이블을 만듭니다. `down`은 이 Compose 프로젝트의 컨테이너를 중지하므로 다른 팀원의 작업 중에는 실행하지 않습니다.

1. 프로젝트 컨테이너가 정상 실행 중일 때 표식을 저장합니다.

```bash
docker compose exec -T postgres sh -ec 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' <<'SQL'
CREATE TABLE IF NOT EXISTS infra_volume_probe (id integer PRIMARY KEY, marker text NOT NULL);
INSERT INTO infra_volume_probe VALUES (1, 'fds-compose-volume-check')
ON CONFLICT (id) DO UPDATE SET marker = EXCLUDED.marker;
SQL
```

2. **볼륨 삭제 옵션 없이** 컨테이너를 재생성합니다.

```bash
docker compose down
docker compose up -d --wait --wait-timeout 180
```

3. 같은 표식이 남았는지 확인합니다.

```bash
docker compose exec -T postgres sh -ec 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "SELECT marker FROM infra_volume_probe WHERE id = 1"'
```

예상 결과는 `fds-compose-volume-check`입니다. 이후 스모크를 다시 실행해 서비스 연결도 확인합니다.
이 테이블은 거래 판정 스키마가 아니라 볼륨 확인용입니다.

## 구성 근거

- [Kafka 공식 이미지와 KRaft 설정](https://hub.docker.com/r/apache/kafka)
- [Kafka 4.1.0 이미지의 데이터 디렉터리·권한](https://github.com/apache/kafka/blob/4.1.0/docker/jvm/Dockerfile)
- [PostgreSQL 공식 이미지의 초기화·볼륨](https://hub.docker.com/_/postgres)
- [Redis 공식 이미지와 저장 방식](https://hub.docker.com/_/redis)
- [Grafana 데이터 소스 프로비저닝](https://grafana.com/docs/grafana/latest/administration/provisioning/#data-sources)

이 구성은 로컬 개발용입니다. 단일 Kafka 노드·Redis AOF·named volume이 운영 환경의 고가용성이나 백업을 보장하지 않습니다.
