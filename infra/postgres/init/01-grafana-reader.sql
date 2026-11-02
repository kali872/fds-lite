-- psql reads values directly from the container environment.
-- SQL initialization avoids executable bind-mount issues on Docker Desktop.
\getenv db_name POSTGRES_DB
\getenv app_user POSTGRES_USER
\getenv reader_password GRAFANA_DB_PASSWORD

SELECT format('CREATE ROLE grafana_reader LOGIN PASSWORD %L', :'reader_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader')
\gexec

ALTER ROLE grafana_reader PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE :"db_name" TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE :"app_user" IN SCHEMA public
    GRANT SELECT ON TABLES TO grafana_reader;
