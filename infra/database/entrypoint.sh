#!/usr/bin/env bash
set -euo pipefail

# Copy initialization files into the image's init directory. This avoids
# relying on executable bits of host bind mounts (especially on Docker Desktop).
install -m 0644 /opt/fds/mysql-init/01-grafana-reader.sh /docker-entrypoint-initdb.d/01-grafana-reader.sh
install -m 0644 /opt/fds/mysql-init/02-create-trade-data.sql /docker-entrypoint-initdb.d/02-create-trade-data.sql

exec /usr/local/bin/docker-entrypoint.sh "$@"
