# C 역할 첫 단계: Python에서 Redis 연결

현재 구현 범위는 비밀번호를 코드에 넣지 않는 Redis 연결과 연결 확인 명령입니다.
계좌 이력·중복 처리·Kafka 오프셋·모델 추론은 아직 구현하지 않았습니다.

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
