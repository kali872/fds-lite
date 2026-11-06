import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env', interpolate=False)


def integer(name, default, minimum=1):
    value = int(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f'{name} must be >= {minimum}')
    return value


def db_options():
    return dict(host=os.getenv('MYSQL_HOST', '127.0.0.1'),
                port=integer('MYSQL_PORT', os.getenv('MYSQL_HOST_PORT', '13306')),
                user=os.getenv('MYSQL_USER', 'fds'), password=os.environ['MYSQL_PASSWORD'],
                database=os.getenv('MYSQL_DATABASE', 'fds_lite'), charset='utf8mb4',
                connect_timeout=5, read_timeout=30, write_timeout=30, autocommit=False)


def bootstrap():
    return os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')


def topic():
    return os.getenv('KAFKA_TOPIC', 'fds.transactions.v1')


def redis_options():
    return dict(host=os.getenv('REDIS_HOST', '127.0.0.1'),
                port=integer('REDIS_PORT', os.getenv('REDIS_HOST_PORT', '16379')),
                password=os.environ['REDIS_PASSWORD'], decode_responses=True,
                socket_connect_timeout=5, socket_timeout=5)
