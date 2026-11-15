import json
import os
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


API_URL = os.environ.get("API_URL", "http://api:8080/api/data")
INPUT_FILE = Path(__file__).with_name("input_data.json")
TOTAL_STEPS = 3


def load_steps():
    with INPUT_FILE.open("r", encoding="utf-8") as file:
        data = json.load(file)

    steps = data.get("steps")
    if not isinstance(steps, list) or len(steps) != TOTAL_STEPS:
        raise ValueError("input_data.json에는 정확히 3개의 step 그룹이 있어야 합니다.")

    for expected_step, group in enumerate(steps, start=1):
        if group.get("step") != expected_step:
            raise ValueError(f"step 순서가 올바르지 않습니다: {expected_step}")
        detections = group.get("detections")
        transactions = group.get("transactions")
        if not isinstance(detections, list) or not isinstance(transactions, list):
            raise ValueError(f"step {expected_step}: detection/transaction 목록이 필요합니다.")
        if len(detections) != 3 or len(transactions) != 3:
            raise ValueError(f"step {expected_step}: 각각 정확히 3개 투플이 필요합니다.")

        for detection, transaction in zip(detections, transactions):
            if detection.get("tx_id") != transaction.get("tx_id"):
                raise ValueError(
                    f"step {expected_step}: detection과 transaction의 tx_id가 일치하지 않습니다."
                )
            if transaction.get("step") != expected_step:
                raise ValueError(
                    f"step {expected_step}: transaction의 step 값이 일치하지 않습니다."
                )

    return steps


def post_pair(detection, transaction):
    payload = {
        "detection": detection,
        "transaction": transaction,
    }
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = Request(
        API_URL,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )

    try:
        with urlopen(request, timeout=15) as response:
            response_text = response.read().decode("utf-8", errors="replace")
            if not 200 <= response.status < 300:
                raise RuntimeError(f"API 응답 오류: HTTP {response.status} {response_text}")
            return response.status, response_text
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"API 응답 오류: HTTP {error.code} {detail}") from error
    except URLError as error:
        raise RuntimeError(f"API에 연결할 수 없습니다: {error.reason}") from error


def ask_yes_no(prompt):
    while True:
        try:
            answer = input(prompt).strip().lower()
        except EOFError:
            print("\n입력이 종료되어 프로그램을 마칩니다.")
            return False
        if answer in ("y", "yes", "예", "ㅇ"):
            return True
        if answer in ("n", "no", "아니오", "ㄴ"):
            return False
        print("y 또는 n으로 입력해 주세요.")


def main():
    steps = load_steps()
    completed_steps = 0
    completed_records = 0

    print("=" * 48)
    print("              PseudoInput CLI")
    print("=" * 48)
    print(f"API 주소: {API_URL}")
    print("총 3개 step, 총 9개 거래 데이터를 전송합니다.")
    print("각 step은 detection/transaction JSON 3쌍으로 구성됩니다.")
    print()

    for group in steps:
        step_number = group["step"]
        print(f"[입력 현황] {completed_steps}/{TOTAL_STEPS}")
        if not ask_yes_no(
            f"Step {step_number}의 데이터 3건을 API로 전송하시겠습니까? (y/n): "
        ):
            print(f"사용자가 중단했습니다. 입력 현황: {completed_steps}/{TOTAL_STEPS}")
            break

        print(f"\n[Step {step_number}] 데이터 전송을 시작합니다.")
        step_success = True

        for index, (detection, transaction) in enumerate(
            zip(group["detections"], group["transactions"]), start=1
        ):
            try:
                status, response_text = post_pair(detection, transaction)
                completed_records += 1
                print(
                    f"  {index}/3 전송 성공: {detection['tx_id']} "
                    f"(HTTP {status})"
                )
                if response_text:
                    print(f"    API 응답: {response_text}")
            except Exception as error:
                step_success = False
                print(f"  {index}/3 전송 실패: {detection['tx_id']}")
                print(f"    원인: {error}")
                print("  현재 step의 나머지 데이터 전송을 중단합니다.")
                break

        if not step_success:
            print(
                f"\n전송이 중단되었습니다. 성공한 거래: {completed_records}/9, "
                f"완료한 step: {completed_steps}/3"
            )
            print("이미 성공한 요청은 DB에 저장되었을 수 있습니다.")
            sys.exit(1)

        completed_steps += 1
        print(f"\n[입력 현황] {completed_steps}/{TOTAL_STEPS}")
        if completed_steps == TOTAL_STEPS:
            print("모든 입력 데이터 전송이 완료되었습니다.")
            break
        print()

    print("\nPseudoInput을 종료합니다.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n사용자에 의해 중단되었습니다.")
        sys.exit(130)
    except Exception as error:
        print(f"[PseudoInput 오류] {error}", file=sys.stderr)
        sys.exit(1)
