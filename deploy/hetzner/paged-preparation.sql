-- Explicit upgrade for an existing canonical database, as its schema owner.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='5min';
\ir ../../crates/tn12-indexer-db/shadow-migrations/017_paged_preparation.sql
COMMIT;
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='5min';
\ir ../../crates/tn12-indexer-db/shadow-migrations/017_paged_preparation_validate.sql
COMMIT;
