#!/bin/bash
set -euo pipefail

RO_USER="${METABASE_ANALYTICS_USER:-metabase_ro}"
RO_PASS="${METABASE_ANALYTICS_PASSWORD:-}"

if [ -z "${RO_PASS}" ]; then
  echo "METABASE_ANALYTICS_PASSWORD is not set; skipping read-only analytics role creation."
  exit 0
fi

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "weather_pipeline_db" <<-EOSQL
  DO \$\$
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${RO_USER}') THEN
      EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${RO_USER}', '${RO_PASS}');
    END IF;
  END
  \$\$;

  GRANT CONNECT ON DATABASE weather_pipeline_db TO "${RO_USER}";
  GRANT USAGE ON SCHEMA public TO "${RO_USER}";
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO "${RO_USER}";
  ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}" IN SCHEMA public
    GRANT SELECT ON TABLES TO "${RO_USER}";
EOSQL
