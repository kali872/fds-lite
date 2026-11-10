"""Create a Redis client without hard-coded credentials or environment mutation."""

import os
from pathlib import Path
from typing import Mapping, Optional

from dotenv import dotenv_values
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry


ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


def _integer(config, name, default, minimum, maximum=None):
    try:
        value = int(config.get(name, default))
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be an integer") from None
    if value < minimum or (maximum is not None and value > maximum):
        raise ValueError(f"{name} is outside the allowed range")
    return value


def create_redis_client(
    env_file: Path = ENV_FILE,
    *,
    environ: Optional[Mapping[str, str]] = None,
) -> Redis:
    """Read root .env, then apply process environment overrides.

    Host Python defaults to 127.0.0.1:REDIS_HOST_PORT (16379).
    A future worker container must set REDIS_HOST=redis, REDIS_PORT=6379.
    No connection is made until a Redis command such as ping() is called.
    """
    # Keep passwords containing ${...} literal; never source .env as shell code.
    config = dict(dotenv_values(env_file, interpolate=False))
    config.update(os.environ if environ is None else environ)

    password = config.get("REDIS_PASSWORD")
    if not password:
        raise ValueError("Set REDIS_PASSWORD in the root .env or environment")
    host = config.get("REDIS_HOST", "127.0.0.1")
    if not host or not host.strip():
        raise ValueError("REDIS_HOST must not be empty")
    host = host.strip()
    local = host in {"127.0.0.1", "localhost", "::1"}
    default_port = config.get("REDIS_HOST_PORT", "16379") if local else "6379"
    port = _integer(config, "REDIS_PORT", default_port, 1, 65535)
    db = _integer(config, "REDIS_DB", "0", 0)

    return Redis(
        host=host,
        port=port,
        db=db,
        password=password,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
        retry=Retry(NoBackoff(), 0),
    )
