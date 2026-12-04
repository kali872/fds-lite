# Shared image for the detector worker and the Kafka replayer.
# Build context is the repository root (see compose.yaml).
FROM python:3.11-slim

# LightGBM needs the OpenMP runtime.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements-state.txt requirements-detector.txt requirements-data.txt ./
RUN pip install --no-cache-dir -r requirements-detector.txt -r requirements-data.txt

COPY services ./services
COPY ml ./ml

ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "services.detector.worker"]
