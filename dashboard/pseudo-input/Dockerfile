FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY input_data.json .
COPY main.py .

ENTRYPOINT ["python", "-u", "main.py"]
