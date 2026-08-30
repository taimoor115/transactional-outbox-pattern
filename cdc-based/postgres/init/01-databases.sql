-- Runs ONCE, the first time the `cdc_pgdata` volume is created.
--
-- The `orders` database already exists (POSTGRES_DB in docker-compose.yml).
-- We only need to add the second one, so the two services genuinely do not
-- share a database. Debezium is pointed at `orders` only.
--
-- If you change this file later you must recreate the volume for it to re-run:
--   docker compose down -v && docker compose up -d

CREATE DATABASE inventory OWNER outbox;
