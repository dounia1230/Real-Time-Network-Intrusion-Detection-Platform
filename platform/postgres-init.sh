#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  --set=writer_password="$SERVING_WRITER_PASSWORD" \
  --set=analyst_password="$SOC_ANALYST_PASSWORD" \
  --set=reader_password="$READER_PASSWORD" <<'SQL'
CREATE DATABASE mlflow;
CREATE DATABASE airflow;
CREATE DATABASE superset;
CREATE DATABASE openmetadata_db;
CREATE DATABASE serving;
CREATE ROLE pipeline_writer LOGIN PASSWORD :'writer_password';
CREATE ROLE soc_analyst LOGIN PASSWORD :'analyst_password';
CREATE ROLE dashboard_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE serving TO pipeline_writer, soc_analyst, dashboard_reader;
\connect serving
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA analytics AUTHORIZATION pipeline_writer;
CREATE SCHEMA governance AUTHORIZATION pipeline_writer;
GRANT USAGE ON SCHEMA analytics TO soc_analyst, dashboard_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline_writer IN SCHEMA analytics GRANT SELECT ON TABLES TO soc_analyst, dashboard_reader;
CREATE TABLE governance.access_log (
  event_id TEXT PRIMARY KEY, actor TEXT NOT NULL, operation TEXT NOT NULL,
  resources JSONB NOT NULL, occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(), details JSONB
);
ALTER TABLE governance.access_log OWNER TO pipeline_writer;
REVOKE ALL ON SCHEMA governance FROM PUBLIC;
SQL
