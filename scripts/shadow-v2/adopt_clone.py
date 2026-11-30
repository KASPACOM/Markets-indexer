#!/usr/bin/env python3
"""Inspect/adopt an isolated physical clone. Never initializes or connects to V1."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import uuid
import sys
import time

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
import clone_provenance

ROOT = Path(__file__).resolve().parents[2]
FORMAT = 'markets-physical-seed/1'
TN10_GENESIS = 'f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370'
MAX_ROW_BYTES = 8 * 1024 * 1024
# This table stores grouped window/cohort evidence (64 + 16 MiB of BYTEA,
# represented as up to 160 MiB of hex in row JSON), not one transaction.
# Keep the transaction/default proof bound unchanged.
TABLE_ROW_LIMITS = {'historical_acceptance_maps': 192 * 1024 * 1024}
MAX_HASH_BYTES = 32 * 1024**3


def expected_migrations():
    return [[int(p.name.split('_')[0]), hashlib.sha384(p.read_bytes()).hexdigest()]
            for p in sorted((ROOT / 'crates/tn12-indexer-db/migrations').glob('*.sql'))]


def validate_identity(database, actual, expected):
    if not database.startswith('markets_v2_') or database != expected.get('database'):
        raise ValueError('requires a dedicated markets_v2_ database')
    if actual != expected:
        raise ValueError('bootstrap identity mismatch')
    uuid.UUID(actual['instance_id'])
    if actual['network'] != 'testnet-10' or actual['genesis_hash'] != TN10_GENESIS:
        raise ValueError('network identity mismatch')
    pin = (ROOT / 'decoder-compatibility.txt').read_text().strip()
    if actual['decoder_revision'] != pin:
        raise ValueError('decoder identity mismatch')
    for key in ('source_id', 'source_revision', 'source_volume', 'clone_volume', 'snapshot_id', 'recovered_lsn'):
        if not isinstance(actual.get(key), str) or not actual[key]:
            raise ValueError('missing bootstrap identity field: ' + key)
    if actual['source_volume'] == actual['clone_volume']:
        raise ValueError('source volume cannot be adopted')


def qualify(c, expected):
    database = c.execute('SELECT current_database()').fetchone()[0]
    if not database.startswith('markets_v2_'):
        raise ValueError('requires a dedicated markets_v2_ database')
    if c.execute("SELECT to_regnamespace('shadow_v2')").fetchone()[0] is not None:
        raise ValueError('database already adopted')
    rows = c.execute('SELECT metadata FROM seed_bootstrap.identity').fetchall()
    if len(rows) != 1:
        raise ValueError('missing bootstrap identity')
    validate_identity(database, rows[0][0], expected)
    clone_provenance.verify(c, expected)
    if c.execute('SELECT pg_is_in_recovery()').fetchone()[0]:
        raise ValueError('clone must be detached from replication')
    recorded = [list(r) for r in c.execute("SELECT version,encode(checksum,'hex') FROM _sqlx_migrations WHERE success ORDER BY version")]
    if recorded != expected_migrations() or c.execute('SELECT EXISTS(SELECT 1 FROM _sqlx_migrations WHERE NOT success)').fetchone()[0]:
        raise ValueError('migration identity mismatch')
    checks = [
        "SELECT EXISTS(SELECT 1 FROM indexer_state WHERE starts_with(key,'live_write_intent:'))",
        "SELECT EXISTS(SELECT 1 FROM indexer_state WHERE starts_with(key,'live_recovery_state:') AND (value->>'phase' IS DISTINCT FROM 'watching' OR value->'activeIncident' IS NOT NULL AND value->'activeIncident'<>'null'::jsonb))",
        'SELECT EXISTS(SELECT 1 FROM wrpc_recovery_intervals WHERE verified_at_ms IS NULL)',
        'SELECT EXISTS(SELECT 1 FROM wrpc_recovery_snapshots)',
        'SELECT EXISTS(SELECT 1 FROM wrpc_inbox_effects)',
        'SELECT EXISTS(SELECT 1 FROM wrpc_inbox_streams WHERE pending_bytes<>0)',
        "SELECT EXISTS(SELECT 1 FROM tn10_live_recovery_plans WHERE phase<>'complete' OR exclusive_writes)",
        "SELECT EXISTS(SELECT 1 FROM indexer_deferred_decodes WHERE status='pending')",
    ]
    if any(c.execute(q).fetchone()[0] for q in checks):
        raise ValueError('unresolved source recovery')
    capacity = c.execute('SELECT retained_bytes,pending_count,byte_limit FROM indexer_deferred_decode_capacity').fetchall()
    actual = c.execute("SELECT COALESCE(sum(octet_length(raw_transaction::text)),0),count(*) FILTER(WHERE status='pending') FROM indexer_deferred_decodes").fetchone()
    if len(capacity) != 1 or capacity[0][:2] != actual or not 0 <= actual[0] <= capacity[0][2]:
        raise ValueError('deferred recovery accounting mismatch')
    row = c.execute("SELECT value FROM indexer_state WHERE key='chain_wrpc_live_cursor'").fetchone()
    if row is None or type(row[0].get('blue_score')) is not int or row[0]['blue_score'] < 0:
        raise ValueError('missing committed checkpoint score')
    score = row[0]['blue_score']
    if c.execute('SELECT EXISTS(SELECT 1 FROM blocks WHERE is_chain_block AND blue_score>%s)', (score,)).fetchone()[0]:
        raise ValueError('persisted state ahead of committed cursor')
    anchors = c.execute("SELECT encode(hash,'hex'),timestamp_ms FROM blocks WHERE is_chain_block AND blue_score=%s", (score,)).fetchall()
    if len(anchors) != 1:
        raise ValueError('exact checkpoint header unavailable; independent node evidence required')
    if len(anchors[0][0]) != 64 or anchors[0][1] < 0:
        raise ValueError('malformed checkpoint header')
    return {'hash': anchors[0][0], 'score': score, 'timestamp_ms': anchors[0][1]}


def tables(c):
    return [r[0] for r in c.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename<>'_sqlx_migrations' ORDER BY tablename")]


def shape(c, table):
    return [list(r) for r in c.execute("SELECT column_name,data_type,udt_name,is_nullable FROM information_schema.columns WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position", (table,))]


def table_proof(c, table, work, active=False):
    """Multiset of SHA256(row JSON bytes), preserving duplicate multiplicity."""
    with tempfile.TemporaryDirectory(prefix='markets-proof-', dir=work) as directory:
        directory = Path(directory)
        raw, ordered = directory / 'rows.hex', directory / 'sorted.hex'
        # Hash in PostgreSQL so large evidence payloads never cross the client
        # boundary. Fetch batches contain only a length and a fixed-size digest.
        row_limit = TABLE_ROW_LIMITS.get(table, MAX_ROW_BYTES)
        # OFFSET 0 keeps PostgreSQL from flattening the subquery and rebuilding
        # large row JSON for the size check and digest independently.
        source = sql.SQL("SELECT to_jsonb(t)::text AS row_json FROM public.{} t").format(sql.Identifier(table))
        if active:
            source += sql.SQL(" WHERE status='active'")
        query = sql.SQL("SELECT octet_length(row_json), CASE WHEN octet_length(row_json)<=%s THEN encode(pg_catalog.sha256(convert_to(row_json,'UTF8')),'hex') END FROM ({} OFFSET 0) serialized").format(source)
        started = time.monotonic()
        def progress(event):
            print(json.dumps({'event': event, 'table': table, 'active': active,
                  'rows': count, 'elapsed_seconds': round(time.monotonic()-started, 1)}), file=sys.stderr, flush=True)
        count = 0
        progress('proof_started')
        with raw.open('xb') as f, c.cursor(name='proof_' + uuid.uuid4().hex) as cur:
            cur.itersize = 4096
            cur.execute(query, (row_limit,))
            for size, row_digest in cur:
                if size > row_limit or row_digest is None:
                    raise ValueError(f'proof row byte quota exceeded: table={table} row={count+1} bytes={size} limit={row_limit}')
                count += 1
                if count * 65 > MAX_HASH_BYTES:
                    raise ValueError('proof disk quota exceeded')
                if count % 100_000 == 0 and shutil.disk_usage(directory).free < count * 130 + 1024**3:
                    raise ValueError('insufficient proof workspace quota')
                f.write(row_digest.encode() + b'\n')
                if count % 1_000_000 == 0:
                    progress('proof_progress')
        subprocess.run(['sort', '--buffer-size=64M', '--parallel=1', '--temporary-directory', str(directory),
                        '--output', str(ordered), str(raw)], env={**os.environ, 'LC_ALL': 'C'}, check=True)
        digest = hashlib.sha256()
        with ordered.open('rb') as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b''):
                digest.update(chunk)
        progress('proof_complete')
        return {'rows': count, 'sha256': digest.hexdigest(), 'columns': shape(c, table)}


def lock_copy(c):
    c.execute("SET LOCAL lock_timeout='5s'; SET LOCAL timezone='UTC'; SET LOCAL bytea_output='hex'")
    c.execute('SELECT pg_advisory_xact_lock(724100281)')
    # This is only called after the dedicated-name and bootstrap identity checks.
    for table in tables(c):
        c.execute(sql.SQL('LOCK TABLE public.{} IN SHARE MODE').format(sql.Identifier(table)))
    c.execute('LOCK TABLE seed_bootstrap.identity IN SHARE MODE')


def proofs(c, work):
    result = {}
    # Small metadata/evidence tables fail quickly before the billion-row scans.
    ordered = c.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename<>'_sqlx_migrations' ORDER BY pg_table_size(format('%I.%I',schemaname,tablename)::regclass),tablename").fetchall()
    for (table,) in ordered:
        result[table] = table_proof(c, table, work)
    return result, table_proof(c, 'covenant_utxos', work, active=True)


def inspect(c, expected, work):
    with c.transaction():
        checkpoint = qualify(c, expected)
        lock_copy(c)
        if qualify(c, expected) != checkpoint:
            raise ValueError('checkpoint changed during qualification')
        state, active = proofs(c, work)
        result = {'format': FORMAT, 'kind': 'physical-clone', 'history_complete': False,
                  'network': expected['network'], 'decoder_revision': expected['decoder_revision'],
                  'source_identity': {k: expected[k] for k in ('network', 'genesis_hash', 'decoder_revision', 'source_id')},
                  'bootstrap_identity': expected, 'checkpoint': checkpoint,
                  'provenance': clone_provenance.verify(c, expected),
                  'migrations': expected_migrations(), 'tables': state, 'active_utxos': active}
    return result


def verify_installed(c, manifest):
    guarded = {r[0] for r in c.execute('SELECT table_name FROM shadow_v2.guarded_tables')}
    if guarded != set(manifest['tables']):
        raise ValueError('guard inventory mismatch')
    for table in guarded:
        count = c.execute("SELECT count(*) FROM pg_trigger WHERE tgrelid=%s::regclass AND tgname IN ('shadow_v2_guard','shadow_v2_write','shadow_v2_truncate') AND tgenabled='O'", ('public.' + table,)).fetchone()[0]
        if count != 3:
            raise ValueError('missing enabled writer guard')


def adopt(c, manifest, expected, work):
    if manifest.get('format') != FORMAT or manifest.get('bootstrap_identity') != expected:
        raise ValueError('manifest identity mismatch')
    if manifest.get('migrations') != expected_migrations():
        raise ValueError('manifest migration mismatch')
    identity = {k: expected[k] for k in ('network', 'genesis_hash', 'decoder_revision', 'source_id')}
    if (manifest.get('source_identity') != identity
            or manifest.get('network') != expected['network']
            or manifest.get('decoder_revision') != expected['decoder_revision']
            or manifest.get('kind') != 'physical-clone'
            or manifest.get('history_complete') is not False):
        raise ValueError('manifest source identity mismatch')
    with c.transaction():
        qualify(c, expected)
        lock_copy(c)
        checkpoint = qualify(c, expected)
        if manifest.get('provenance') != clone_provenance.verify(c, expected):
            raise ValueError('manifest provenance mismatch')
        if checkpoint != manifest.get('checkpoint'):
            raise ValueError('checkpoint proof changed')
        state, active = proofs(c, work)
        if state != manifest.get('tables') or active != manifest.get('active_utxos'):
            raise ValueError('retained state proof mismatch')
        c.execute((ROOT / 'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text())
        c.execute('INSERT INTO shadow_v2.identity(network,instance_id) VALUES(%s,%s)', (expected['network'], expected['instance_id']))
        c.execute('SELECT shadow_v2.install_guards()')
        c.execute('UPDATE shadow_v2.control SET checkpoint_hash=%s,checkpoint_score=%s,history_start_hash=%s,history_start_score=%s,history_start_ms=%s,seed_manifest=%s,ready=false,source_validated=false',
                  (bytes.fromhex(checkpoint['hash']), checkpoint['score'], bytes.fromhex(checkpoint['hash']), checkpoint['score'], checkpoint['timestamp_ms'], Jsonb(manifest)))
        verify_installed(c, manifest)
        after, after_active = proofs(c, work)
        if after != state or after_active != active:
            raise ValueError('post-adoption state proof mismatch')
        clone_provenance.verify(c, expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['inspect-clone', 'seed-adopt-clone'])
    parser.add_argument('--identity', required=True, help='reviewed bootstrap identity JSON')
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--work', required=True, help='owned temporary proof directory on isolated DEV storage')
    args = parser.parse_args()
    expected = json.loads(Path(args.identity).read_text())
    work = Path(args.work)
    if not work.is_dir():
        raise ValueError('proof workspace missing')
    with psycopg.connect(os.environ['SHADOW_DATABASE_URL'], autocommit=True) as c:
        if args.command == 'inspect-clone':
            manifest = inspect(c, expected, work)
            with Path(args.manifest).open('x') as f:
                json.dump(manifest, f, indent=2)
                f.write('\n')
        else:
            adopt(c, json.loads(Path(args.manifest).read_text()), expected, work)
    print(json.dumps({'command': args.command, 'complete': True, 'ready': False}))


if __name__ == '__main__':
    main()
