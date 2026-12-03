#!/usr/bin/env bash
# FDS-Lite 시연 환경을 한 번에 켭니다: Docker 확인 -> 환경 점검 -> 서비스 실행 -> 웹 화면 열기
#
#   scripts/start_demo.sh                 시작 (이미 켜져 있으면 상태만 확인)
#   scripts/start_demo.sh --seed FILE     Redis 초기값(.zip/.csv)이 비어 있을 때 함께 적재
#   scripts/start_demo.sh --no-open       브라우저를 열지 않음
#   scripts/start_demo.sh stop            서비스 중지 (데이터는 유지)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SEED=""
OPEN=1
ACTION="start"
while [ $# -gt 0 ]; do
  case "$1" in
    stop) ACTION="stop" ;;
    --no-open) OPEN=0 ;;
    --seed) shift; SEED="${1:-}" ;;
    -h|--help) sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "알 수 없는 옵션: $1 (도움말: --help)" >&2; exit 2 ;;
  esac
  shift
done

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
ok()   { printf '  \033[32m[OK]\033[0m   %s\n' "$*"; }
warn() { printf '  \033[33m[주의]\033[0m %s\n' "$*"; }
die()  { printf '  \033[31m[실패]\033[0m %s\n' "$*" >&2; exit 1; }

# .env 에서 값 하나를 읽는다 (셸로 실행하지 않음)
env_value() {
  local line
  line="$(grep -E "^$1=" .env 2>/dev/null | tail -n 1 || true)"
  printf '%s' "${line#*=}"
}

docker_ready() { docker info >/dev/null 2>&1; }

ensure_docker() {
  command -v docker >/dev/null 2>&1 || die "docker 명령을 찾을 수 없습니다. Docker Desktop을 설치하세요."
  if docker_ready; then ok "Docker 실행 중"; return; fi
  if [ "$(uname)" = "Darwin" ]; then
    warn "Docker가 꺼져 있어 Docker Desktop을 실행합니다. (최대 2분 대기)"
    open -a Docker || die "Docker Desktop을 열지 못했습니다. 직접 실행한 뒤 다시 시도하세요."
    for _ in $(seq 1 60); do docker_ready && { ok "Docker 준비 완료"; return; }; sleep 2; done
  fi
  die "Docker가 준비되지 않았습니다. Docker Desktop을 실행한 뒤 다시 시도하세요."
}

if [ "$ACTION" = "stop" ]; then
  say "서비스 중지 (데이터 볼륨은 유지됩니다)"
  docker_ready || die "Docker가 꺼져 있습니다."
  docker compose stop
  ok "중지 완료. 다시 켜려면: scripts/start_demo.sh"
  exit 0
fi

say "1. 환경 점검"
ensure_docker

if [ ! -f .env ]; then
  cp .env.example .env
  warn ".env가 없어 .env.example을 복사했습니다. 로컬 시연용 기본값입니다(공유하지 마세요)."
fi
if [ -z "$(env_value MYSQL_PASSWORD)" ]; then
  python3 scripts/prepare_mysql_env.py >/dev/null && ok ".env에 MySQL 설정을 추가했습니다."
fi
ok ".env 확인"

[ -f ml/models/fraud_model.joblib ] || die "모델 파일 ml/models/fraud_model.joblib 이 없습니다. 모델 담당에게 받아 이 위치에 두세요."
ok "모델 파일"
[ -f data/raw/paysim.csv ] || die "PaySim 원본 data/raw/paysim.csv 가 없습니다. Kaggle PaySim을 받아 이 위치에 두세요."
ok "PaySim 원본 데이터"

case "$ROOT" in
  *"/Library/Mobile Documents/"*|*"/Desktop/"*|*"/Documents/"*)
    warn "iCloud 동기화 폴더일 수 있습니다. MySQL 마운트 오류가 나면 ~/dev 같은 경로로 옮기세요." ;;
esac

# 탐지 Worker 수 (Kafka 파티션이 4개라 1~4). 환경변수 > .env > 기본 4
WORKERS="${WORKER_REPLICAS:-$(env_value WORKER_REPLICAS)}"; WORKERS="${WORKERS:-4}"
case "$WORKERS" in 1|2|3|4) ;; *) die "WORKER_REPLICAS는 1~4 여야 합니다. (현재: $WORKERS)" ;; esac
export WORKER_REPLICAS="$WORKERS"

say "2. 서비스 실행 (첫 실행은 이미지 빌드로 몇 분 걸립니다)"
docker compose up -d --build --wait --wait-timeout 300 || {
  echo
  echo "상태 확인: docker compose ps   /   로그: docker compose logs --tail=100 <서비스>" >&2
  die "서비스 시작에 실패했습니다."
}
ok "서비스 실행 완료 (탐지 Worker ${WORKERS}개)"

say "3. Redis 초기값 확인"
RUN_ID="$(env_value FDS_RUN_ID)"; RUN_ID="${RUN_ID:-test379-v1}"
case "$RUN_ID" in *[!A-Za-z0-9_-]*|"") die "FDS_RUN_ID에는 영문, 숫자, _, - 만 쓸 수 있습니다." ;; esac
seeded() {
  [ "$(printf 'EXISTS fds:state:%s:ready\n' "$RUN_ID" \
      | docker compose exec -T redis sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli' 2>/dev/null | tr -d '[:space:]')" = "1" ]
}
if seeded; then
  ok "초기값 적재됨 (run_id=$RUN_ID)"
elif [ -n "$SEED" ]; then
  [ -f "$SEED" ] || die "초기값 파일을 찾을 수 없습니다: $SEED"
  SEED_ABS="$(cd "$(dirname "$SEED")" && pwd)/$(basename "$SEED")"
  case "$SEED_ABS" in *.zip|*.csv) ;; *) die "초기값 파일은 .zip 또는 .csv 여야 합니다." ;; esac
  docker compose run --rm --no-deps -v "$SEED_ABS:/seed/redis_init.${SEED_ABS##*.}:ro" worker \
    python -m services.state.init_history "/seed/redis_init.${SEED_ABS##*.}" --run-id "$RUN_ID" \
    || die "초기값 적재에 실패했습니다. 위 오류를 확인하세요."
  docker compose restart worker >/dev/null
  ok "초기값 적재 완료"
else
  warn "Redis 초기값이 아직 없습니다. 워커가 거래를 처리하지 못합니다."
  warn "초기값 파일(.zip/.csv)로 다시 실행하세요: scripts/start_demo.sh --seed <파일>"
fi

say "4. 웹 화면"
PORT="$(env_value WEB_HOST_PORT)"; PORT="${PORT:-18090}"
URL="http://127.0.0.1:$PORT"
for _ in $(seq 1 30); do
  curl -fsS "$URL/health" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "$URL/health" >/dev/null 2>&1 || die "웹 화면이 응답하지 않습니다. docker compose logs web 으로 확인하세요."
ok "웹 화면 준비 완료"

if [ -z "$(env_value DISCORD_WEBHOOK_URL)" ]; then
  warn "DISCORD_WEBHOOK_URL이 비어 있어 Discord 알림은 전송되지 않습니다. (.env에 설정 후 docker compose up -d --force-recreate alert)"
fi

GRAFANA_PORT="$(env_value GRAFANA_HOST_PORT)"; GRAFANA_PORT="${GRAFANA_PORT:-13000}"
printf '\n  웹 화면   %s\n  Grafana   http://127.0.0.1:%s\n  중지      scripts/start_demo.sh stop\n\n' "$URL" "$GRAFANA_PORT"
if [ "$OPEN" = "1" ]; then
  if command -v open >/dev/null 2>&1; then open "$URL"
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$URL" >/dev/null 2>&1 || true; fi
fi
