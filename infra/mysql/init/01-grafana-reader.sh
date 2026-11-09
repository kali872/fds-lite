# Intentionally not executable: the official entrypoint sources this file,
# providing docker_process_sql and the authenticated local root connection.
# Never enable shell tracing here: environment values contain credentials.
if [[ ! "$MYSQL_DATABASE" =~ ^[a-zA-Z0-9_]+$ ]]; then
    echo 'MYSQL_DATABASE must contain only ASCII letters, digits or underscores' >&2
    exit 1
fi
: "${GRAFANA_DB_PASSWORD:?Set GRAFANA_DB_PASSWORD}"

# Quote apostrophes and disable backslash escaping for these SQL literals.
reader_password=${GRAFANA_DB_PASSWORD//\'/\'\'}
docker_process_sql <<EOSQL
SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES';
CREATE USER IF NOT EXISTS 'grafana_reader'@'%' IDENTIFIED BY '${reader_password}';
ALTER USER 'grafana_reader'@'%' IDENTIFIED BY '${reader_password}';
GRANT SELECT ON \`${MYSQL_DATABASE}\`.* TO 'grafana_reader'@'%';
EOSQL
unset reader_password
