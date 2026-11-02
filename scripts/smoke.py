"""Run non-destructive infrastructure checks using Python's standard library.

Start the stack with `docker compose up -d --wait` first.
This creates and removes only a uniquely named Kafka topic and Redis key.
It does not stop containers, delete volumes, or create application tables.
"""

import base64
import json
import subprocess
import sys
import uuid
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]


def compose(*args, input_text=None):
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=90,
    )
    if result.returncode:
        # Do not print resolved Compose configuration or credentials.
        raise RuntimeError(f"docker compose {args[0]} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def kafka(tool, *args, input_text=None):
    return compose(
        "exec", "-T", "kafka", f"/opt/kafka/bin/{tool}",
        "--bootstrap-server", "kafka:9092", *args, input_text=input_text,
    )


def redis(*args):
    return compose(
        "exec", "-T", "redis", "sh", "-ec",
        'export REDISCLI_AUTH="$REDIS_PASSWORD"; exec redis-cli --raw "$@"',
        "--", *args,
    )


def get_json(url, username=None, password=None):
    request = Request(url)
    if username is not None:
        encoded = base64.b64encode(f"{username}:{password}".encode()).decode()
        request.add_header("Authorization", f"Basic {encoded}")
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def main():
    config = json.loads(compose("config", "--format", "json"))
    pg_result = compose(
        "exec", "-T", "postgres", "sh", "-ec",
        'export PGPASSWORD="$POSTGRES_PASSWORD"; '
        'exec psql -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
        '-v ON_ERROR_STOP=1 -Atc "SELECT 1"',
    )
    if pg_result != "1":
        raise RuntimeError("PostgreSQL query returned an unexpected result")
    print("PASS PostgreSQL authenticated query")

    token = uuid.uuid4().hex
    key = f"fds:infra-smoke:{token}"
    try:
        if redis("SET", key, token, "EX", "120") != "OK":
            raise RuntimeError("Redis SET failed")
        if redis("GET", key) != token:
            raise RuntimeError("Redis GET did not match")
        print("PASS Redis authenticated SET/GET")
    finally:
        redis("DEL", key)

    topic = f"fds-infra-smoke-{token}"
    created = False
    try:
        kafka(
            "kafka-topics.sh", "--create", "--topic", topic,
            "--partitions", "4", "--replication-factor", "1",
        )
        created = True
        payload = json.dumps({"type": "infra-smoke", "id": token})
        kafka("kafka-console-producer.sh", "--topic", topic, input_text=payload + "\n")
        received = kafka(
            "kafka-console-consumer.sh", "--topic", topic,
            "--from-beginning", "--max-messages", "1", "--timeout-ms", "20000",
        )
        if json.loads(received).get("id") != token:
            raise RuntimeError("Kafka round-trip payload did not match")
        print("PASS Kafka 4-partition topic and producer/consumer round trip")
    finally:
        if created:
            kafka("kafka-topics.sh", "--delete", "--topic", topic)

    grafana = config["services"]["grafana"]
    port = grafana["ports"][0]["published"]
    url = f"http://127.0.0.1:{port}"
    if get_json(url + "/api/health").get("database") != "ok":
        raise RuntimeError("Grafana internal database is not healthy")
    print("PASS Grafana HTTP health")
    env = grafana["environment"]
    health = get_json(
        url + "/api/datasources/uid/fds-postgres/health",
        env["GF_SECURITY_ADMIN_USER"], env["GF_SECURITY_ADMIN_PASSWORD"],
    )
    if health.get("status") != "OK":
        raise RuntimeError("Grafana PostgreSQL datasource is not healthy")
    print("PASS Grafana -> PostgreSQL read-only datasource connection")
    print("All infrastructure smoke checks passed.")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, KeyError, HTTPError, URLError,
            subprocess.TimeoutExpired, FileNotFoundError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
