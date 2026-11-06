# 실제 구현 구조: 모델 단일 판정

CSV replay → Kafka(key=sender account) → worker → LightGBM → MySQL 결과·이력·outbox.
Redis는 빠른 이력 조회용 캐시이며 MySQL의 잠긴 계좌 상태와 버전이 같을 때 사용합니다.
Grafana는 MySQL을 읽습니다. notifier는 outbox의 REVIEW 결과를 Discord로 보냅니다.
규칙 기반 사기 판정은 없습니다. 입력 검증·중복 처리는 시스템 일관성 코드입니다.

## 처리 순서와 장애

1. JSON·메시지 키를 검증합니다.
2. MySQL에서 계좌 행을 FOR UPDATE로 잠급니다.
3. 같은 거래 ID·같은 정규화 payload면 기존 결과를 반환합니다. 다른 payload면 거부합니다.
4. Redis 버전이 MySQL 상태와 같으면 캐시 이력을 사용합니다. 없거나 다르면 MySQL 이력으로 계산합니다.
5. 현재 거래 이전의 특징을 계산해 모델로 판정합니다.
6. 결과·계좌 이력·알림 outbox를 한 DB 트랜잭션에서 commit합니다.
7. Redis에 버전이 더 오래된 내용을 덮어쓰지 않는 Lua 동기화를 수행합니다.
8. 성공 후 Kafka의 다음 offset을 명시적으로 commit합니다.

DB commit 전 실패는 rollback합니다. commit 후 Redis·offset 단계에서 실패하면 재처리 시
이미 저장한 결과를 사용하고 최신 DB 이력으로 캐시를 복구합니다. 거래 ID와 hash가 기준이며
중복 때 현재 모델로 재판정하지 않습니다. Redis가 연결되지 않으면 재시도하며 진행을 멈춥니다.
MySQL·Redis·Kafka 전체가 하나의 원자적 트랜잭션인 것은 아닙니다.

잘못된 JSON·ID 충돌·계좌의 이전 step 거래는 MySQL fds_rejections에 원본 Kafka 위치와
payload hash를 기록한 뒤 offset을 넘깁니다. 원본 재처리는 Kafka 보관 기간·원본 CSV를 이용해
운영자가 원인을 고쳐 수행해야 합니다. 자동으로 늦은 거래를 과거 상태에 끼워 넣지 않습니다.

## 이력과 모델 계약

입력: amount, type_code, history_count, history_sum, sender_balance_before,
amount_balance_ratio, exhausts_balance. sender_balance_before는 원본 oldbalanceOrg(거래 직전 잔액)이며
거래 후 newbalanceOrig·newbalanceDest·정답은 입력에 포함하지 않습니다.
잔액 대비 비율과 소진 여부는 모델에 주는 특징일 뿐 그 자체로 경고를 결정하는 규칙은 아닙니다.
판정은 오직 학습 모델 점수와 검증 구간에서 선택한 임계값으로 결정합니다.
이력은 해당 계좌의 최근 100건 중 같은 step(1시간)에 속한, 이미 처리한 거래입니다.
현재 거래와 미래 step은 제외합니다. 같은 step 내부는 원본 순서를 재현하며 실제 분·초로 해석하지 않습니다.
학습과 온라인 모두 fds/features.py를 호출합니다. 이 범위를 바꾸면 feature_version을 바꾸고 재학습합니다.

초기 계좌 상태가 빈 온라인 재생과 학습의 이력을 맞추려면 원본 처음부터 순서대로 재생합니다.
오프라인 검증 구간은 이전 구간의 과거 이력으로 warm-up되어 있습니다. 중간 구간만 재생하면
같은 warm-up 상태를 준비하지 않는 한 특징이 달라질 수 있습니다.

## 알림 전달

웹훅이 비어 있으면 전송하지 않고 outbox를 보존합니다. Discord를 설정하면 기존 대기 알림도
전송 대상이 되므로 실데이터·데모 프로젝트를 구분합니다. leased outbox로 재시도·429 backoff를 처리합니다.
정상 재처리에서는 outbox가 중복 생성되지 않습니다. 하지만 Discord가 받은 직후 DB 표시 전에
프로세스가 죽으면 외부 알림이 중복될 수 있습니다(at-least-once). 외부 exactly-once를 보장하지 않습니다.
웹훅 리다이렉트는 따르지 않으며 @everyone 등 mention은 비활성화합니다.

## 보존·확장 한계

MySQL 결과·계좌 상태는 자동 삭제하지 않습니다. Redis 캐시는 24시간 만료 후 복구 가능합니다.
단일 Kafka·MySQL·Redis이며 운영용 HA가 아닙니다. Kafka 파티션 4개, 같은 소비 그룹의 워커를
1·2·4개로 비교합니다. 파티션보다 많은 워커는 해당 Topic 소비를 동시에 늘리지 못합니다.
계좌별 DB 잠금이 있으므로 한 계좌에 몰린 부하는 병렬로 빨라지지 않을 수 있습니다.
보관 정책·민감정보 관리·보안 스캔·실제 서비스 데이터 검증은 추가 과제입니다.
