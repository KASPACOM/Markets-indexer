#!/usr/bin/env python3
"""Full format-2 local recovery base, including resumable unfinished plans.

Restoration is isolated and fenced. A successful restore writes a receipt; a
checksum-only export is never a verified recovery base.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import psycopg
from psycopg import sql
from snapshot import (atomic_manifest, connect, copy_out, digest, migrations,
                      pg_environment, pg_tool, restore_transaction, verify_export_decoder)

FORMAT = 'tn10-split-recovery-base/1'


def state(c):
    identity = c.execute('SELECT to_jsonb(i) FROM shadow_v2.identity i').fetchone()[0]
    control = c.execute('SELECT to_jsonb(c) FROM shadow_v2.control c').fetchone()[0]
    plan = c.execute('SELECT to_jsonb(p) FROM shadow_v2.plans p WHERE id=%s', (control['active_plan'],)).fetchone()
    sequence = c.execute('SELECT coalesce(max(sequence),0) FROM shadow_v2.completions').fetchone()[0]
    return {'identity': identity, 'control': control, 'active_plan': plan[0] if plan else None,
            'completion_sequence': sequence, 'migrations': migrations(c)}


def backup(args):
    directory = Path(args.output)
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    with connect(args.source_env) as c:
        c.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        # The snapshot keeper is intentionally idle while the bounded pg_dump
        # child runs. Override only this transaction, never the database policy.
        c.execute("SET LOCAL timezone='UTC'; SET LOCAL bytea_output='hex'; SET LOCAL idle_in_transaction_session_timeout=0")
        frozen = state(c)
        control = frozen['control']
        if frozen['identity']['format_version'] != 2 or not control['source_validated'] or not control['checkpoint_hash']:
            raise ValueError('recovery base requires admitted format-2 canonical state')
        if control['active_plan'] is not None and frozen['active_plan'] is None:
            raise ValueError('active recovery plan is absent')
        verify_export_decoder(c, args.decoder_revision)
        snapshot_id = c.execute('SELECT pg_export_snapshot()').fetchone()[0]
        major = c.info.server_version//10000
        subprocess.run([pg_tool('pg_dump', major), '--format=custom', '--compress=1', '--no-owner',
                        '--snapshot='+snapshot_id, '--file='+str(directory/'database.dump')],
                       env=pg_environment(args.source_env), check=True, timeout=10800)
        active = copy_out(c, "SELECT * FROM covenant_utxos WHERE status='active' ORDER BY txid,vout", directory/'active-utxos.copy')
    manifest = {'format': FORMAT, 'state': frozen, 'decoder_revision': args.decoder_revision,
                'postgres_major': major, 'active_utxos': active,
                'database_sha256': digest(directory/'database.dump')}
    atomic_manifest(directory, manifest)
    return manifest


def restore(args):
    directory = Path(args.input)
    manifest = json.loads((directory/'manifest.json').read_text())
    if manifest.get('format') != FORMAT or manifest['decoder_revision'] != args.decoder_revision:
        raise ValueError('recovery base format or decoder mismatch')
    if digest(directory/'database.dump') != manifest['database_sha256'] or digest(directory/'active-utxos.copy') != manifest['active_utxos']['sha256']:
        raise ValueError('recovery base checksum mismatch')
    frozen = manifest['state']
    if frozen['identity']['instance_id'] != args.instance_id:
        raise ValueError('recovery base instance mismatch')
    with connect(args.target_env) as c:
        if c.execute("SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname IN ('public','shadow_v2'))").fetchone()[0]:
            raise ValueError('restore requires an empty isolated target')
        major = c.info.server_version//10000
        if major != manifest['postgres_major']:
            raise ValueError('restore requires matching PostgreSQL major')
    validation = sql.SQL("""
DO $validate$
BEGIN
    IF (SELECT count(*) FROM shadow_v2.identity)<>1
       OR (SELECT to_jsonb(i) FROM shadow_v2.identity i) IS DISTINCT FROM {identity}::jsonb
       OR (SELECT format_version FROM shadow_v2.identity)<>2
       OR (SELECT count(*) FROM shadow_v2.control)<>1
       OR (SELECT to_jsonb(c) FROM shadow_v2.control c) IS DISTINCT FROM {control}::jsonb
       OR (SELECT to_jsonb(p) FROM shadow_v2.plans p WHERE id=(SELECT active_plan FROM shadow_v2.control))
          IS DISTINCT FROM {plan}::jsonb
       OR (SELECT coalesce(max(sequence),0) FROM shadow_v2.completions)<>{sequence}
    THEN RAISE EXCEPTION 'restored split state mismatch'; END IF;
    IF (SELECT count(*) FROM pg_temp.shadow_restore_expected_utxos)<>{rows}
       OR EXISTS ((SELECT * FROM public.covenant_utxos WHERE status='active')
                  EXCEPT ALL (SELECT * FROM pg_temp.shadow_restore_expected_utxos))
       OR EXISTS ((SELECT * FROM pg_temp.shadow_restore_expected_utxos)
                  EXCEPT ALL (SELECT * FROM public.covenant_utxos WHERE status='active'))
    THEN RAISE EXCEPTION 'restored UTXO set mismatch'; END IF;
    -- Keep epoch, owner and exact unfinished plan. Normal lease takeover resumes
    -- the plan; this restored database cannot serve before new node admission.
    UPDATE shadow_v2.control SET ready=false,source_validated=false,source_checked_at=NULL;
    UPDATE shadow_v2.serving SET ready=false;
END $validate$;
""").format(identity=sql.Literal(json.dumps(frozen['identity'])), control=sql.Literal(json.dumps(frozen['control'])),
             plan=sql.Literal(json.dumps(frozen['active_plan']) if frozen['active_plan'] is not None else None),
             sequence=sql.Literal(frozen['completion_sequence']), rows=sql.Literal(manifest['active_utxos']['rows']))
    restore_transaction(directory, pg_environment(args.target_env), major, validation.as_string())
    receipt = {'format': 'tn10-split-restore-receipt/1', 'manifest_sha256': digest(directory/'manifest.json'),
               'instance_id': args.instance_id, 'completion_sequence': frozen['completion_sequence'],
               'revision': frozen['control']['revision'], 'decoder_revision': args.decoder_revision,
               'source_history_used': False}
    receipt_path = Path(args.receipt)
    with receipt_path.open('x') as out:
        json.dump(receipt, out, sort_keys=True); out.write('\n'); out.flush(); os.fsync(out.fileno())
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('backup'); p.add_argument('--source-env', default='SHADOW_DATABASE_URL'); p.add_argument('--output', required=True)
    p.add_argument('--decoder-revision', required=True)
    p = sub.add_parser('restore'); p.add_argument('--target-env', default='SHADOW_RESTORE_DATABASE_URL'); p.add_argument('--input', required=True)
    p.add_argument('--decoder-revision', required=True); p.add_argument('--instance-id', required=True); p.add_argument('--receipt', required=True)
    args = parser.parse_args()
    {'backup': backup, 'restore': restore}[args.command](args)


if __name__ == '__main__': main()
