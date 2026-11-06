#!/usr/bin/env bash
set -euo pipefail

# Docker Desktop may report bind-mounted files as executable even when their
# host mode is 0644. Copy into the container filesystem so the official
# entrypoint reliably sources the non-executable initialization script.
cp /opt/fds/mysql-init/01-grafana-reader.sh /docker-entrypoint-initdb.d/01-grafana-reader.sh
chmod 0644 /docker-entrypoint-initdb.d/01-grafana-reader.sh
exec /usr/local/bin/docker-entrypoint.sh "$@"
