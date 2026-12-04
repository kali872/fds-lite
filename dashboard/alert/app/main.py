import os
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator

app = FastAPI(title="FDS Discord Alert", docs_url=None, redoc_url=None)
KST = ZoneInfo("Asia/Seoul")

TYPE_LABELS = {
    "TRANSFER": "이체",
    "PAYMENT": "결제",
    "CASH_OUT": "현금 인출",
    "CASH_IN": "현금 입금",
    "DEBIT": "직불 거래",
}


class SuspiciousAlert(BaseModel):
    is_suspicious: bool
    processed_at: datetime
    tx_id: str = Field(min_length=1)
    nameOrig: str = Field(min_length=1)
    type: str = Field(min_length=1)

    @field_validator("processed_at")
    @classmethod
    def timestamp_must_include_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("processed_at must include a timezone offset")
        return value


def format_message(alert: SuspiciousAlert) -> str:
    local_time = alert.processed_at.astimezone(KST)
    formatted_time = local_time.strftime("%Y.%m.%d %H:%M")
    transaction_type = TYPE_LABELS.get(alert.type.upper(), alert.type)

    return (
        "!! 이상 거래 발생 !!\n"
        f"시각: {formatted_time}\n"
        f"거래 계좌: {alert.nameOrig}\n"
        f"거래 유형: {transaction_type}"
    )


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/internal/alerts/suspicious")
async def send_suspicious_alert(alert: SuspiciousAlert):
    if not alert.is_suspicious:
        return {"status": "ignored", "reason": "not suspicious"}

    webhook_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook_url:
        raise HTTPException(
            status_code=503,
            detail="DISCORD_WEBHOOK_URL is not configured",
        )

    message = format_message(alert)
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.post(webhook_url, json={"content": message})
            response.raise_for_status()
    except httpx.HTTPError as exc:
        # Webhook URL이나 응답 본문은 로그에 남기지 않는다.
        raise HTTPException(status_code=502, detail="Discord webhook delivery failed") from exc

    return {"status": "sent"}
