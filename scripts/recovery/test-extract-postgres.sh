#!/usr/bin/env bash
# Hosted-only synthetic compatibility proof, never an original-installation backup.
set -euo pipefail
fixture_dir=$(mktemp -d)
fixture_container="agent1-restore-fixture-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
restore_container="${fixture_container}-restored"
fixture_image='postgres:16-bookworm@sha256:cd0e9518bda5f2ea667ff84d22795d089720c883f288e215d97ce57437e8ef37'
trap 'docker rm -fv "$restore_container" "$fixture_container" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$fixture_container" --network none \
  -e POSTGRES_HOST_AUTH_METHOD=trust "$fixture_image"
for attempt in $(seq 1 30); do
  if docker exec "$fixture_container" pg_isready -U postgres; then break; fi
  sleep 2
done
docker exec "$fixture_container" psql -U postgres -v ON_ERROR_STOP=1 \
  -c 'CREATE TABLE restore_fixture AS SELECT 42 AS sentinel;'
python3 scripts/recovery/test_capture_postgres.py "$fixture_container"
docker exec -u postgres "$fixture_container" pg_basebackup -U postgres \
  --pgdata=- --format=tar --wal-method=fetch --checkpoint=fast \
  --compress=gzip:1 --manifest-checksums=SHA256 > "$fixture_dir/base.tar.gz"
python3 - "$fixture_dir" <<'PY'
import hashlib, importlib.util, pathlib, sys
spec = importlib.util.spec_from_file_location('extract_original', 'scripts/recovery/extract-original-backup.py')
module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
root = pathlib.Path(sys.argv[1]); source = root / 'base.tar.gz'
with source.open('rb') as stream:
    digest = hashlib.file_digest(stream, 'sha256').hexdigest()
with source.open('rb') as stream:
    # Only this tiny disposable fixture bypasses the production 200GiB reserve.
    receipt = module.extract(stream, root / 'pgdata', source.stat().st_size, digest,
                             max_bytes=256 * 1024**2, reserve_bytes=0)
assert receipt['fullStreamChecksumVerified'] and not receipt['restoreVerified']
print('Synthetic PostgreSQL archive extracted and checksummed; recovery remains unverified.')
PY
docker run --rm --network none -v "$fixture_dir/pgdata:/backup:ro" \
  --entrypoint pg_verifybackup "$fixture_image" /backup
docker run -d --name "$restore_container" --network none \
  -v "$fixture_dir/pgdata:/var/lib/postgresql/data" "$fixture_image"
for attempt in $(seq 1 30); do
  if docker exec "$restore_container" pg_isready -U postgres; then break; fi
  sleep 2
done
restored_value=$(docker exec "$restore_container" psql -U postgres -XqAt -v ON_ERROR_STOP=1 \
  -c 'SELECT sentinel FROM restore_fixture;')
test "$restored_value" = 42
printf '%s\n' 'Disposable PostgreSQL fixture restored and queried; original installation remains untested.'
