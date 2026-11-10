FROM python:3.11-slim-bookworm@sha256:a83ba18aef0f865b1a4a611c2cf460fe446f2795673bbb9fe43be570439e3b39
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY fds ./fds
COPY infra/database/schema.sql ./infra/database/schema.sql
RUN useradd --uid 10001 --create-home fds && mkdir -p /data /models \
    && chown -R fds:fds /app /data /models
USER fds
CMD ["python", "-m", "fds.worker"]
