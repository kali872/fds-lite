"""Run with: python -m services.state.check_connection"""

import sys
from uuid import uuid4

from redis.exceptions import AuthenticationError, ConnectionError, RedisError, TimeoutError

from .redis_client import create_redis_client


def verify_connection(client):
    """Check a unique, short-lived study key and clean up only that key."""
    if client.ping() is not True:
        raise RuntimeError("PING did not return True")
    print("PASS Python -> Redis PING: True")

    token = uuid4().hex
    key = f"study:c:connection:{token}"
    created = False
    try:
        # NX avoids replacing even an unexpectedly existing key; TTL covers crashes.
        created = bool(client.set(key, token, nx=True, ex=60))
        if not created:
            raise RuntimeError("Study key already exists; nothing was overwritten")
        if client.get(key) != token:
            raise RuntimeError("GET did not match the saved value")
        print("PASS study key SET/GET")
    finally:
        if created:
            client.delete(key)
    print("PASS study key cleanup")


def main():
    client = None
    try:
        client = create_redis_client()
        verify_connection(client)
        return 0
    except AuthenticationError:
        print("FAIL Redis authentication: check REDIS_PASSWORD in .env", file=sys.stderr)
    except (ConnectionError, TimeoutError):
        print(
            "FAIL Redis connection: check Docker, Redis, host and port",
            file=sys.stderr,
        )
    except (ValueError, RuntimeError) as exc:
        print(f"FAIL {exc}", file=sys.stderr)
    except RedisError:
        print("FAIL Redis command; no credentials were printed", file=sys.stderr)
    finally:
        if client is not None:
            client.close()
    return 1


if __name__ == "__main__":
    sys.exit(main())
