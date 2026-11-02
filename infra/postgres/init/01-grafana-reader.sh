#!/bin/sh
set -eu

# Runs only when PostgreSQL initializes an empty data volume.
# psql quoting keeps passwords and identifiers out of SQL interpolation.
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v ON_ERROR_STOP=1 \
    --set=db_name="$POSTGRES_DB" \
    --set=app_user="$POSTGRES_USER" \
    --set=reader_password="$GRAFANA_DB_PASSWORD" <<'SQL'
CREATE ROLE grafana_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE :"db_name" TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE :"app_user" IN SCHEMA public
    GRANT SELECT ON TABLES TO grafana_reader;
SQL
