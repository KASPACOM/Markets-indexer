#!/usr/bin/env bash
# Runs as postgres, against the new clone volume only, before any TCP listener.
set -euo pipefail
umask 077
: "${PGDATA:?}" "${SOURCE_VOLUME_ID:?}" "${CLONE_VOLUME_ID:?}" "${INSTANCE_ID:?}"
: "${SOURCE_REVISION:?}" "${DECODER_REVISION:?}" "${SNAPSHOT_ID:?}" "${ADMIN_PASSWORD_FILE:?}"
[[ "$SOURCE_VOLUME_ID" != "$CLONE_VOLUME_ID" ]]
[[ "$PGDATA" == /var/lib/postgresql/data/pgdata ]]
[[ "$(cat "$PGDATA/PG_VERSION")" == "${EXPECTED_PG_MAJOR:-15}" ]]
for file in postgresql.conf postgresql.auto.conf pg_hba.conf; do
  [[ ! -L "$PGDATA/$file" ]]
done
if [[ -e "$PGDATA/markets-v2-bootstrap-complete" ]]; then
  [[ "$(cat "$PGDATA/markets-v2-bootstrap-complete")" == "$INSTANCE_ID:$CLONE_VOLUME_ID" ]]
  exit 0
fi
if [[ -e "$PGDATA/markets-v2-bootstrap-started" ]]; then
  echo 'Incomplete clone bootstrap; preserve this volume for inspection.' >&2
  exit 1
fi
for value in "$INSTANCE_ID" "$SOURCE_VOLUME_ID" "$CLONE_VOLUME_ID" "$SOURCE_REVISION" "$DECODER_REVISION" "$SNAPSHOT_ID"; do
  [[ "$value" =~ ^[a-zA-Z0-9-]+$ ]]
done
password=$(cat "$ADMIN_PASSWORD_FILE")
[[ "$password" =~ ^[a-f0-9]{64}$ ]]
printf '%s\n' "$INSTANCE_ID:$CLONE_VOLUME_ID" > "$PGDATA/markets-v2-bootstrap-started"
pg_controldata "$PGDATA" > "$PGDATA/markets-v2-source-control.txt"
for file in standby.signal recovery.signal; do
  if [[ -e "$PGDATA/$file" ]]; then unlink "$PGDATA/$file"; fi
done
# Replace inherited connection/archive hooks and configuration on the copy.
: > "$PGDATA/postgresql.auto.conf"
cat > "$PGDATA/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
password_encryption = 'scram-sha-256'
ssl = off
max_connections = 40
shared_buffers = '${POSTGRES_SHARED_BUFFERS:-16GB}'
work_mem = '16MB'
maintenance_work_mem = '512MB'
max_wal_size = '16GB'
checkpoint_timeout = '15min'
archive_mode = off
shared_preload_libraries = ''
logging_collector = off
EOF
printf '%s\n' 'local all all trust' 'host all all 127.0.0.1/32 scram-sha-256' > "$PGDATA/pg_hba.conf"
# Start a Unix-socket-only server for transactional credential replacement.
# No TCP service exists until all checks below pass.
socket_dir="$PGDATA/markets-bootstrap-socket"
mkdir -p "$socket_dir"
chmod 700 "$socket_dir"
stop_bootstrap() { pg_ctl -D "$PGDATA" -m fast -w stop > /dev/null; }
# Cleanup is best-effort; the normal stop below must succeed before completion.
trap 'stop_bootstrap > /dev/null 2>&1 || true' EXIT
pg_ctl -D "$PGDATA" -o "-c listen_addresses='' -c unix_socket_directories=$socket_dir -c log_min_error_statement=panic" -l "$PGDATA/markets-bootstrap-server.log" -w start > /dev/null
export CLONE_ADMIN_PASSWORD="$password"
unset password
psql -X -v ON_ERROR_STOP=1 -h "$socket_dir" -U postgres -d postgres > /dev/null <<'SQL'
\getenv new_password CLONE_ADMIN_PASSWORD
BEGIN;
CREATE ROLE markets_seed_admin LOGIN SUPERUSER PASSWORD :'new_password';
DO $$DECLARE r record; BEGIN FOR r IN SELECT rolname FROM pg_roles WHERE rolcanlogin AND rolname<>'markets_seed_admin' LOOP EXECUTE format('ALTER ROLE %I NOLOGIN PASSWORD NULL',r.rolname); END LOOP; END$$;
ALTER DATABASE tn10_indexer_dev RENAME TO markets_v2_dev;
COMMIT;
SQL
unset CLONE_ADMIN_PASSWORD
psql -X -v ON_ERROR_STOP=1 -h "$socket_dir" -U markets_seed_admin -d markets_v2_dev > /dev/null <<SQL
BEGIN;
CREATE SCHEMA seed_bootstrap;
CREATE TABLE seed_bootstrap.identity(singleton boolean PRIMARY KEY CHECK(singleton), metadata jsonb NOT NULL);
INSERT INTO seed_bootstrap.identity SELECT true,jsonb_build_object('instance_id','$INSTANCE_ID','database','markets_v2_dev','network','testnet-10','source_id','tn10-canonical-$SOURCE_REVISION','source_revision','$SOURCE_REVISION','decoder_revision','$DECODER_REVISION','genesis_hash','f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370','source_volume','$SOURCE_VOLUME_ID','clone_volume','$CLONE_VOLUME_ID','snapshot_id','$SNAPSHOT_ID','recovered_lsn',(pg_control_checkpoint()).redo_lsn::text);
COMMIT;
SQL
psql -X -v ON_ERROR_STOP=1 -h "$socket_dir" -U markets_seed_admin -d markets_v2_dev > /dev/null <<'SQL'
DO $$BEGIN IF EXISTS(SELECT 1 FROM pg_roles WHERE rolcanlogin AND rolname<>'markets_seed_admin') OR (SELECT count(*) FROM seed_bootstrap.identity)<>1 THEN RAISE EXCEPTION 'clone isolation verification failed'; END IF; END$$;
SQL
stop_bootstrap
trap - EXIT
printf '%s\n' "$INSTANCE_ID:$CLONE_VOLUME_ID" > "$PGDATA/markets-v2-bootstrap-complete"
sync
