# Compose 검증 기록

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
| `sh -n infra/postgres/init/01-grafana-reader.sh` | 통과 |
| `.env` Git 제외 확인 | 통과 |
| `git diff --check` | 통과 |
| 네 컨테이너 healthy | 미확인: 최초 이미지 다운로드 진행 중 |
| Kafka·Redis·PostgreSQL 실제 동작 | 미확인: 이미지 다운로드 후 스모크 실행 필요 |
| Grafana→PostgreSQL 연결 | 미확인: 이미지 다운로드 후 스모크 실행 필요 |
| 컨테이너 재생성 후 DB 데이터 유지 | 미확인: 아래 절차로 확인 필요 |
| 다른 팀원 PC 실행 | 미확인 |

정적 설정 검증 통과는 실제 서비스 기동·연결 성공을 의미하지 않습니다.
이미지 버전·멀티플랫폼 digest를 고정했지만 AMD64 실제 실행과 보안 스캔을 완료한 것은 아닙니다.

## 다운로드 이후 실행 검증

저장소 루트에서, `.env`를 준비한 상태로 실행합니다.

```bash
docker compose up -d --wait --wait-timeout 180
docker compose ps
python3 scripts/smoke.py
```

스모크는 임시 Kafka Topic·Redis 키를 생성·삭제합니다. 데이터 볼륨은 삭제하지 않고 컨테이너도 재시작하지 않습니다.
통과하면 위 표에 실행 환경과 결과를 갱신합니다. 실행하지 않은 항목은 미확인으로 남깁니다.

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
