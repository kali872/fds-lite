"""Real Kafka/Redis/model/PR14 API/MySQL smoke test in disposable resources.

Run with the detector Python environment from the repository root:
python -m scripts.verify_worker_integration
Requires local fds-lite infrastructure and origin/pr-14 Git ref.
Never migrates the existing application DB or changes the demo Redis history.
"""

import io
import json
import os
import secrets
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import URLError
from urllib.request import urlopen

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

from services.state.redis_client import create_redis_client

ROOT = Path(__file__).resolve().parents[1]


def command(args, *, input=None, timeout=120):
    completed = subprocess.run(
        args,
        input=input,
        capture_output=True,
        text=True,
        cwd=ROOT,
        timeout=timeout,
        check=False,
    )
    if completed.returncode:
        # No SQL input, container environment or credentials in error output.
        raise RuntimeError(f"{args[0]} command failed (exit {completed.returncode})")
    return completed.stdout.strip()


def mysql(sql):
    return command(
        [
            "docker",
            "exec",
            "-i",
            "fds-lite-mysql-1",
            "sh",
            "-ec",
            'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -uroot -N',
        ],
        input=sql,
    )


def main():
    token = secrets.token_hex(5)
    database, user = "worker_it_" + token, "wit_" + token
    password = secrets.token_hex(24)
    topic, group, run_id = (
        "fds.worker-it." + token,
        "worker-it-" + token,
        "worker-it-" + token,
    )
    container, image = "fds-worker-it-" + token, "fds-worker-pr14-it:" + token
    redis = create_redis_client()
    admin = producer = None
    created_db = created_user = created_topic = created_container = False
    image_built = False
    try:
        redis.ping()
        ready = redis.get("fds:state:test379-v1:ready")
        if not ready:
            raise RuntimeError("Load the step378 snapshot into test379-v1 first")
        seed = json.loads(ready)
        before_seed_size = redis.hlen(seed["seed_key"])
        # Borrow the immutable seed, but create only independent mutable keys.
        redis.set("fds:state:" + run_id + ":ready", ready, nx=True)
        print(
            "STEP 1: isolated Redis run prepared; demo snapshot unchanged", flush=True
        )

        with TemporaryDirectory(prefix="fds-worker-it-") as temporary:
            directory = Path(temporary)
            archive = subprocess.run(
                ["git", "archive", "origin/pr-14", "dashboard/API"],
                cwd=ROOT,
                capture_output=True,
                check=True,
            ).stdout
            with tarfile.open(fileobj=io.BytesIO(archive)) as source:
                for member in source.getmembers():
                    target = (directory / member.name).resolve()
                    if (
                        not target.is_relative_to(directory.resolve())
                        or member.issym()
                        or member.islnk()
                    ):
                        raise RuntimeError("Unsafe archive entry")
                source.extractall(directory)
            print(
                "STEP 2: building the actual PR14 Java API (first build downloads Maven/Java)",
                flush=True,
            )
            build = subprocess.run(
                ["docker", "build", "-t", image, str(directory / "dashboard/API")],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=900,
                check=False,
            )
            if build.returncode:
                print(build.stderr[-3500:], file=sys.stderr, flush=True)
                raise RuntimeError("PR14 API build failed")
            image_built = True
            mysql(f"CREATE DATABASE `{database}`;\n")
            created_db = True
            mysql(f"CREATE USER '{user}'@'%' IDENTIFIED BY '{password}';\n")
            created_user = True
            mysql(f"GRANT ALL PRIVILEGES ON `{database}`.* TO '{user}'@'%';\n")
            env_file = directory / "api.env"
            env_file.write_text(
                f"DB_URL=jdbc:mysql://fds-lite-mysql-1:3306/{database}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC\n"
                f"DB_USER={user}\nDB_PASSWORD={password}\n"
                "ALERT_URL=http://127.0.0.1:1\n",
                encoding="utf-8",
            )
            env_file.chmod(0o600)
            command(
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    container,
                    "--network",
                    "fds-lite_fds",
                    "--env-file",
                    str(env_file),
                    "-p",
                    "127.0.0.1::8080",
                    image,
                ]
            )
            created_container = True
            port = command(
                [
                    "docker",
                    "inspect",
                    "--format",
                    '{{(index (index .NetworkSettings.Ports "8080/tcp") 0).HostPort}}',
                    container,
                ]
            )
            base_url = "http://127.0.0.1:" + port
            for _ in range(60):
                try:
                    with urlopen(
                        base_url + "/api/query/step/379", timeout=2
                    ) as response:
                        json.load(response)
                    break
                except (URLError, OSError):
                    time.sleep(1)
            else:
                raise RuntimeError("PR14 API did not become ready")
            print(
                "STEP 3: actual PR14 API connected to isolated MySQL schema", flush=True
            )

            admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:19092")
            admin.create_topics(
                [NewTopic(topic, num_partitions=2, replication_factor=1)]
            )
            created_topic = True
            producer = KafkaProducer(bootstrap_servers="127.0.0.1:19092", acks="all")
            destination = "C1286084959"
            initial_count = int(redis.hget(seed["seed_key"], destination) or 0)
            # IDs cannot collide with real PaySim row IDs; DB is isolated too.
            transactions = []
            for index, kind in enumerate(("PAYMENT", "TRANSFER", "CASH_OUT")):
                tx = {
                    "schema_version": "1.0",
                    "tx_id": f"paysim-v1:{10**12 + index}",
                    "step": 379,
                    "nameOrig": "Cworker-it-" + token,
                    "nameDest": destination,
                    "type": kind,
                    "amount": 181.0,
                    "oldbalanceOrg": 0.0 if index == 2 else 181.0,
                }
                metadata = producer.send(
                    topic, key=destination.encode(), value=json.dumps(tx).encode()
                ).get(timeout=30)
                transactions.append((tx, metadata))
            producer.flush()
            settings = dict(
                os.environ,
                KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:19092",
                KAFKA_TOPIC=topic,
                KAFKA_GROUP_ID=group,
                FDS_RUN_ID=run_id,
                FDS_MODEL_PATH=str(ROOT / "ml/models/fraud_model.joblib"),
                FDS_API_URL=base_url + "/api/data",
            )
            print("STEP 4: running the real worker for 3 Kafka messages", flush=True)
            worker = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "services.detector.worker",
                    "--max-messages",
                    "3",
                ],
                cwd=ROOT,
                env=settings,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            if worker.returncode:
                print(worker.stderr[-2500:], file=sys.stderr, flush=True)
                raise RuntimeError("Worker failed")
            with urlopen(base_url + "/api/query/step/379", timeout=10) as response:
                rows = json.load(response)
            assert len(rows) == 2
            assert {row["tx_id"] for row in rows} == {
                tx["tx_id"] for tx, _ in transactions[1:]
            }
            assert all(
                row["schema_version"] == "1.0" and row["nameDest"] == destination
                for row in rows
            )
            assert all(
                "orig_tx_count" not in row and "amount_ratio" not in row for row in rows
            )
            assert mysql(f"SELECT COUNT(*) FROM `{database}`.TransactionData;\n") == "2"
            assert mysql(f"SELECT COUNT(*) FROM `{database}`.DetectionData;\n") == "2"
            part = TopicPartition(topic, transactions[-1][1].partition)
            inspector = KafkaConsumer(
                bootstrap_servers="127.0.0.1:19092",
                group_id=group,
                enable_auto_commit=False,
            )
            try:
                expected_offset = transactions[-1][1].offset + 1
                assert inspector.committed(part) == expected_offset
                # A redelivered DB duplicate must not be silently acknowledged.
                tx = transactions[-1][0]
                producer.send(
                    topic, key=destination.encode(), value=json.dumps(tx).encode()
                ).get(timeout=30)
                duplicate = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "services.detector.worker",
                        "--max-messages",
                        "1",
                    ],
                    cwd=ROOT,
                    env=settings,
                    capture_output=True,
                    text=True,
                    timeout=120,
                    check=False,
                )
                assert duplicate.returncode == 1 and "409" in duplicate.stderr
                assert inspector.committed(part) == expected_offset
            finally:
                inspector.close(autocommit=False)
            import hashlib

            count_key = (
                "fds:state:"
                + run_id
                + ":dest:"
                + hashlib.sha256(destination.encode()).hexdigest()
            )
            assert json.loads(redis.get(count_key))["count"] == initial_count + 3
            assert redis.hlen(seed["seed_key"]) == before_seed_size
            print(
                "PASS Kafka -> Redis -> shared LightGBM -> PR14 Java HTTP API -> MySQL -> query",
                flush=True,
            )
            print(
                "PASS 3 input messages, 2 model results, exact offset commit, duplicate409 not committed",
                flush=True,
            )
            print(
                "PASS original demo snapshot and application DB were not modified",
                flush=True,
            )
    finally:
        if producer is not None:
            producer.close(timeout=10)
        if created_topic and admin is not None:
            admin.delete_topics([topic])
            admin.delete_groups([group])
        if admin is not None:
            admin.close()
        if created_container:
            command(["docker", "rm", "-f", container])
        if created_db:
            mysql(f"DROP DATABASE `{database}`;\n")
        if created_user:
            mysql(f"DROP USER '{user}'@'%';\n")
        if image_built:
            command(["docker", "image", "rm", image])
        for key in redis.scan_iter(match="fds:state:" + run_id + ":*", count=100):
            redis.unlink(key)
        redis.close()
        print(
            "CLEANUP: disposable topic/group, Redis keys, API, test schema/user/image removed",
            flush=True,
        )


if __name__ == "__main__":
    main()
