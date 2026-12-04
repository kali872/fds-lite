"""거래 전송 모듈: PaySim 거래를 거래 JSON 규격으로 Kafka에 보냅니다.

- 메시지 값: 거래 JSON (tx_json.py 규격)
- 메시지 키: nameDest
- 순서: step 오름차순, 같은 step 안에서는 원본 행 순서
- 기본값: test 구간(step 379~)부터 전송

실행 예시 (저장소 맨 위 폴더에서):
    # Kafka 없이 화면에만 출력 (형식 확인용)
    python services/data/replayer.py --dry-run --limit 5

    # 초당 100건으로 1,000건 전송
    python services/data/replayer.py --rate 100 --limit 1000

    # 속도 제한 없이 최대한 빠르게 전부 전송
    python services/data/replayer.py --rate 0

    # 중복 거부 테스트: 100건마다 방금 보낸 거래를 한 번 더 보냄 (같은 tx_id)
    python services/data/replayer.py --rate 50 --limit 500 --duplicate-every 100

Kafka 주소와 토픽은 옵션 또는 환경변수로 바꿀 수 있습니다.
    --bootstrap  (환경변수 KAFKA_BOOTSTRAP_SERVERS, 기본 127.0.0.1:19092, Compose 내부에서는 kafka:9092)
    --topic      (환경변수 KAFKA_TX_TOPIC, 기본 fds.transactions)
"""
import argparse
import json
import os
import sys
import time

from tx_json import kafka_key, load_transactions, to_tx_json


def make_producer(bootstrap: str):
    from kafka import KafkaProducer  # pip install kafka-python
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        linger_ms=5,
    )


def main():
    parser = argparse.ArgumentParser(description="PaySim 거래를 Kafka로 전송")
    parser.add_argument("--input", default="data/raw/paysim.csv")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TX_TOPIC", "fds.transactions"))
    parser.add_argument("--start-step", type=int, default=379, help="이 step부터 전송 (기본: test 구간)")
    parser.add_argument("--limit", type=int, default=0, help="보낼 건수 (0이면 전부)")
    parser.add_argument("--rate", type=float, default=100, help="초당 전송 건수 (0이면 제한 없음)")
    parser.add_argument("--duplicate-every", type=int, default=0,
                        help="N건마다 직전 거래를 한 번 더 전송 (중복 거부 테스트, 0이면 안 함)")
    parser.add_argument("--dry-run", action="store_true", help="Kafka에 보내지 않고 화면에 출력")
    args = parser.parse_args()

    print(f"원본 읽는 중: {args.input} (step {args.start_step}부터)")
    df = load_transactions(args.input, args.start_step)
    if args.limit > 0:
        df = df.head(args.limit)
    total = len(df)
    if total == 0:
        print(f"전송할 거래가 0건입니다. --start-step({args.start_step}) 값을 확인하세요 "
              f"(PaySim step 범위: 1~743).", file=sys.stderr)
        sys.exit(1)
    print(f"전송 대상: {total:,}건")

    producer = None if args.dry_run else make_producer(args.bootstrap)
    if producer:
        print(f"Kafka: {args.bootstrap} / 토픽: {args.topic} / 속도: "
              f"{'제한 없음' if args.rate <= 0 else f'초당 {args.rate:g}건'}")

    # Kafka 전송은 비동기라서 send()가 끝나도 실제 성공 여부는 나중에 알 수 있음
    # -> 실패 콜백으로 실패 건수와 첫 오류를 모아 두었다가 마지막에 확인
    failures = {"count": 0, "first": None}

    def on_error(exc):
        failures["count"] += 1
        if failures["first"] is None:
            failures["first"] = repr(exc)

    def send(tx):
        if producer:
            # 키/값을 직접 bytes로 바꿔서 보냄 (kafka-python 3.x serializer 경고 방지)
            future = producer.send(args.topic,
                                   key=kafka_key(tx).encode("utf-8"),
                                   value=json.dumps(tx, ensure_ascii=False).encode("utf-8"))
            future.add_errback(on_error)
        else:
            print(json.dumps(tx, ensure_ascii=False))

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    start = time.perf_counter()
    sent = dup = 0
    stop_reason = None  # None이면 끝까지 보냄
    try:
        for i, row in enumerate(df.itertuples(index=False), start=1):
            if interval:
                wait = start + (sent + dup) * interval - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
            tx = to_tx_json(row)
            send(tx)
            sent += 1
            if args.duplicate_every and i % args.duplicate_every == 0:
                send(tx)  # 같은 tx_id로 한 번 더
                dup += 1
            if not args.dry_run and sent % 10000 == 0:
                elapsed = time.perf_counter() - start
                print(f"  {sent:,}/{total:,}건 요청 (초당 {sent / elapsed:,.0f}건)")
    except KeyboardInterrupt:
        stop_reason = "중단됨 (Ctrl+C)"
    except Exception as exc:  # 토픽 없음, 연결 끊김 등 send() 자체가 실패한 경우
        stop_reason = f"전송 중 오류: {exc!r}"
    finally:
        if producer:
            try:
                producer.flush(timeout=30)  # 남은 메시지를 보내고 성공/실패 결과를 받음
            except Exception as exc:
                failures["count"] += 1
                failures["first"] = failures["first"] or f"flush 실패: {exc!r}"
            producer.close()

    elapsed = max(time.perf_counter() - start, 1e-9)
    requested = sent + dup
    summary = (f"{requested:,}건 요청 (원본 {sent:,}건 + 중복 {dup:,}건), "
               f"{elapsed:,.1f}초, 초당 {requested / elapsed:,.0f}건")

    if stop_reason or failures["count"]:
        print(f"실패: {summary}", file=sys.stderr)
        if stop_reason:
            print(f"  - {stop_reason}", file=sys.stderr)
        if failures["count"]:
            print(f"  - Kafka 전송 실패 {failures['count']:,}건, 첫 오류: {failures['first']}",
                  file=sys.stderr)
        sys.exit(130 if stop_reason == "중단됨 (Ctrl+C)" else 1)

    print(f"완료: {summary}" + ("" if args.dry_run else ", 전송 실패 0건"))

if __name__ == "__main__":
    main()
