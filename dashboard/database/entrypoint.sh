#!/usr/bin/env bash
set -euo pipefail

install -m 0644 /opt/fds/mysql-init/01-grafana-reader.sh /docker-entrypoint-initdb.d/01-grafana-reader.sh
install -m 0644 /opt/fds/mysql-init/02-create-dashboard-tables.sql /docker-entrypoint-initdb.d/02-create-dashboard-tables.sql
install -m 0644 /opt/fds/mysql-init/03-create-ground-truth-data.sql /docker-entrypoint-initdb.d/03-create-ground-truth-data.sql

exec /usr/local/bin/docker-entrypoint.sh "$@"
