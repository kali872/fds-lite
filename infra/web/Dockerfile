# FDS-Lite web screen. Build context is the repository root (see compose.yaml).
FROM python:3.11-slim

WORKDIR /app
COPY requirements-web.txt ./
RUN pip install --no-cache-dir -r requirements-web.txt

COPY services/__init__.py ./services/__init__.py
COPY services/web ./services/web

ENV PYTHONUNBUFFERED=1
EXPOSE 8090
CMD ["uvicorn", "services.web.app:app", "--host", "0.0.0.0", "--port", "8090"]
