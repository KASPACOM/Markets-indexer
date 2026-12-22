#!/usr/bin/env python3
"""Opt-in compact bank seed/replay. DSNs are named environment variables.

Canonical state is read-only here except selector publication and acknowledgements.
Bank owners require SET session_replication_role for exact captured-effect replay.
Never give those credentials to the API. No database creation or source deletion.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from contextlib import contextmanager

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from snapshot import pg_environment, pg_tool, public_tables
import foreign_keys

ROOT = Path(__file__).resolve().parents[2]
BANK_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/004_serving_bank.sql'
PAGE_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/005_serving_pages.sql'
RECEIPT_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/006_serving_receipts.sql'
METADATA_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/006_serving_metadata.sql'
KEY_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/007_serving_indexed_keys.sql'
ROLE_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/008_serving_replay_role.sql'
PORTFOLIO_UNDO_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/009_serving_portfolio_undo.sql'
UNDO_BATCH_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/010_serving_undo_batches.sql'
BANK_KEY_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/011_serving_bank_key.sql'
TOKEN_UNDO_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/015_serving_token_undo.sql'
BUDGET_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/019_serving_projection_budget.sql'
REFRESH_UNDO_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/020_serving_refresh_undo.sql'
IDENTITY_COUNT_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/025_identity_pending_count.sql'
PAGE_COMMIT_SQL = ROOT / 'crates/tn12-indexer-db/shadow-migrations/024_serving_page_commit.sql'
# Decode the candidate, never the indexed column. Invalid or uppercase evidence
# did not match encode(bytea, 'hex') before and must not acquire new matches.
GENESIS_MATCH = "c.genesis_txid=CASE WHEN s.evidence->>'transaction_id' ~ '^([0-9a-f][0-9a-f])*$' THEN decode(s.evidence->>'transaction_id','hex') END"
REORG_LOCK, BUILDER_LOCK = 73421001, 73421002
BANK_LOCKS = {'a': 73421003, 'b': 73421004}
MAX_PAGE = 128


@contextmanager
def stage(name, **fields):
    started = time.monotonic()
    succeeded = False
    try:
        yield
        succeeded = True
    finally:
        print(json.dumps(dict(stage=name, elapsed_ms=round((time.monotonic()-started)*1000),
                              succeeded=succeeded, **fields)), flush=True)


def migrate(source_env, bank_envs):
    # Explicit rollout step before the new worker starts. The old worker can
    # still use apply_delta after rollback; no records or checkpoints change.
    with connect(source_env) as source:
        require(identity(source)['format_version'] == 2, 'wrong canonical format')
        source.execute('SELECT pg_advisory_lock(%s)', (BUILDER_LOCK,))
        for label, env in zip(('a','b'), bank_envs):
            with connect(env) as bank, bank.transaction():
                ident = identity(bank)
                require(ident['format_version'] == 3 and ident['instance_id'] == identity(source)['instance_id'],
                        'migration requires matching serving bank')
                require(one(bank,'SELECT bank FROM serving_v2.bank')['bank'] == label, 'wrong bank label')
                bank.execute(PAGE_SQL.read_text())
                bank.execute(RECEIPT_SQL.read_text())
                bank.execute(METADATA_SQL.read_text())
                bank.execute(KEY_SQL.read_text())
                bank.execute(ROLE_SQL.read_text())
                bank.execute(PORTFOLIO_UNDO_SQL.read_text())
                bank.execute(UNDO_BATCH_SQL.read_text())
                bank.execute(BANK_KEY_SQL.read_text())
                bank.execute(TOKEN_UNDO_SQL.read_text())
                bank.execute(BUDGET_SQL.read_text())
                bank.execute(REFRESH_UNDO_SQL.read_text())
                bank.execute(PAGE_COMMIT_SQL.read_text())
                install_identity_count(bank)


def install_identity_count(connection):
    if one(connection,"SELECT to_regclass('public.indexer_deferred_decodes') IS NOT NULL AS installed")['installed']:
        connection.execute(IDENTITY_COUNT_SQL.read_text())



def require(value, message):
    if not value:
        raise ValueError(message)


def connect(env):
    return psycopg.connect(os.environ[env], autocommit=True, row_factory=dict_row)


def one(c, query, args=()):
    row = c.execute(query, args).fetchone()
    require(row is not None, 'required row absent')
    return row


def identity(c):
    return one(c, 'SELECT network,instance_id,format_version FROM shadow_v2.identity')


def copy_query(source, bank, query, table):
    with source.cursor().copy(sql.SQL('COPY ({}) TO STDOUT').format(sql.SQL(query))) as reader:
        with bank.cursor().copy(sql.SQL('COPY {} FROM STDIN').format(sql.SQL(table))) as writer:
            for block in reader:
                writer.write(block)


def metadata(bank, value, generation):
    # Explicit columns keep canonical ownership fields out of a serving database.
    columns = ('checkpoint_hash','checkpoint_score','history_start_hash','history_start_score',
               'history_start_ms','seed_manifest','revision','retained_bytes','max_retained_bytes',
               'epoch','source_checked_at','source_validated')
    assignments = sql.SQL(',').join(sql.SQL('{0}=r.{0}').format(sql.Identifier(col)) for col in columns)
    bank.execute(sql.SQL('UPDATE shadow_v2.control c SET {},active_plan=NULL,ready=true,generation=%s '
                        'FROM jsonb_populate_record(NULL::shadow_v2.control,%s) r').format(assignments),
                 (generation, Jsonb(value)))


def table_digest(c, table):
    digest = hashlib.sha256()
    count = 0
    # Stream a deterministic multiset. The DB may spill the sort; qualification
    # must include its temporary-space budget on representative volume.
    query = sql.SQL('COPY (SELECT to_jsonb(t)::text FROM public.{} t ORDER BY to_jsonb(t)::text COLLATE "C") TO STDOUT').format(sql.Identifier(table))
    with c.cursor().copy(query) as rows:
        for block in rows:
            digest.update(block)
            count += bytes(block).count(b'\n')
    return count, digest.hexdigest()


def seed(source_env, bank_envs, recovery=False):
    """Both pre-provisioned empty banks share one source snapshot/checkpoint."""
    with connect(source_env) as source, tempfile.TemporaryDirectory(prefix='markets-serving-') as tmp:
        require(identity(source)['format_version'] == 2, 'canonical database must be format 2')
        source.execute('SELECT pg_advisory_lock(%s)', (BUILDER_LOCK,))
        with source.transaction():
            source.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            control = one(source, 'SELECT to_jsonb(c) AS metadata,active_plan,owner_id,checkpoint_hash,revision FROM shadow_v2.control c FOR SHARE')
            require(control['active_plan'] is None and control['owner_id'] is None, 'seed requires drained canonical writer')
            require(not one(source, 'SELECT ready FROM shadow_v2.serving')['ready'], 'cannot reseed published banks')
            completion=source.execute('SELECT * FROM shadow_v2.completions ORDER BY sequence DESC LIMIT 1').fetchone()
            require(recovery or completion is None,'seed before starting split ingestion; recovery seed must be explicit')
            base_sequence,base_cursor,base_epoch=0,0,0
            if completion is not None:
                require(bytes(completion['target_hash'])==bytes(control['checkpoint_hash']) and completion['revision']==control['revision'],'recovery seed checkpoint mismatch')
                base_sequence,base_cursor,base_epoch=completion['sequence'],completion['undo_end'],completion['reorg_epoch']
            require_retained_undo(source,base_sequence)
            snapshot = one(source, 'SELECT pg_export_snapshot() AS id')['id']
            major = source.info.server_version // 10000
            archive = Path(tmp) / 'public.dump'
            subprocess.run([pg_tool('pg_dump',major), '--format=custom', '--no-owner', '--no-acl',
                            '--schema=public', '--snapshot='+snapshot, '--file='+str(archive)],
                           env=pg_environment(source_env), check=True, timeout=3600)
            tables = sorted(r['tablename'] for r in source.execute("SELECT tablename FROM pg_tables WHERE schemaname='public'"))
            expected = {name: table_digest(source, name) for name in tables}
            ident = identity(source)
            canonical_db = one(source, 'SELECT current_database() AS name')['name']
            used = {canonical_db}
            for label, env in zip(('a','b'), bank_envs):
                with connect(env) as bank:
                    db = one(bank, 'SELECT current_database() AS name')['name']
                    require(db not in used, 'canonical and bank database names must be distinct')
                    used.add(db)
                    require(one(bank, "SELECT count(*) AS n FROM pg_tables WHERE schemaname NOT IN ('pg_catalog','information_schema')")['n'] == 0, 'bank must be empty')
                    with bank.transaction():
                        bank.execute('DROP SCHEMA public')  # Empty only; deliberately no CASCADE.
                        bank.execute(BANK_SQL.read_text())
                        if one(source,"SELECT to_regclass('shadow_v2.identity_pending_count') IS NOT NULL AS installed")['installed']:
                            bank.execute('CREATE TABLE shadow_v2.identity_pending_count(singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),pending bigint NOT NULL CHECK(pending>=0)); INSERT INTO shadow_v2.identity_pending_count VALUES(true,0)')
                            definition=one(source,"SELECT pg_get_functiondef('shadow_v2.account_identity_pending()'::regprocedure) AS definition")['definition']
                            bank.execute(definition)
                        bank.execute(PAGE_SQL.read_text())
                        bank.execute(METADATA_SQL.read_text())
                        bank.execute(KEY_SQL.read_text())
                        bank.execute(ROLE_SQL.read_text())
                        bank.execute(PORTFOLIO_UNDO_SQL.read_text())
                        bank.execute(UNDO_BATCH_SQL.read_text())
                        bank.execute(BANK_KEY_SQL.read_text())
                        bank.execute(TOKEN_UNDO_SQL.read_text())
                        bank.execute('INSERT INTO serving_v2.bank(bank,instance_id,network,decoder_revision,checkpoint_hash,revision) VALUES(%s,%s,%s,%s,%s,%s)',
                            (label,ident['instance_id'],ident['network'],control['metadata']['seed_manifest']['decoder_revision'],control['checkpoint_hash'],control['revision']))
                        bank.execute('INSERT INTO shadow_v2.identity(network,instance_id,format_version) VALUES(%s,%s,3)', (ident['network'],ident['instance_id']))
                        bank.execute(BUDGET_SQL.read_text())
                        bank.execute(REFRESH_UNDO_SQL.read_text())
                        bank.execute(PAGE_COMMIT_SQL.read_text())
                    subprocess.run([pg_tool('pg_restore',major), '--dbname='+db, '--no-owner','--no-acl','--exit-on-error',str(archive)],
                                   env=pg_environment(env), check=True, timeout=3600)
                    with bank.transaction():
                        copy_query(source,bank,'SELECT * FROM shadow_v2.acceptance_events','shadow_v2.acceptance_events')
                        copy_query(source,bank,f"SELECT s.* FROM shadow_v2.steps s WHERE s.kind='apply' AND EXISTS(SELECT 1 FROM public.covenants c WHERE {GENESIS_MATCH})",'shadow_v2.steps')
                        metadata(bank,control['metadata'],0)
                        for name in tables:
                            require(table_digest(bank,name) == expected[name], 'seed row digest differs: '+name)
                        bank.execute('UPDATE serving_v2.bank SET building=false,verified=true,sequence=%s,delta_cursor=%s,reorg_epoch=%s',(base_sequence,base_cursor,base_epoch))
                        bank.execute('UPDATE shadow_v2.control SET ready=false')
                        install_identity_count(bank)
                    source.execute('UPDATE shadow_v2.bank_progress SET checkpoint_hash=%s,revision=%s,sequence=%s,reorg_epoch=%s WHERE bank=%s',
                                   (control['checkpoint_hash'],control['revision'],base_sequence,base_epoch,label))
            print(json.dumps({'status':'seeded','tables':len(tables),'checkpoint':bytes(control['checkpoint_hash']).hex(),'ready':False}))


def fence_bank(bank):
    require(bank.execute("SELECT 1 FROM serving_v2.bank WHERE building AND build_epoch=nullif(current_setting('serving_v2.epoch',true),'')::bigint FOR UPDATE").fetchone() is not None,
            'serving builder lost its epoch')


def set_capture(bank, enabled):
    with bank.transaction():
        fence_bank(bank)
        bank.execute('UPDATE serving_v2.bank SET capture_projection=%s',(enabled,))


def reverse_projection(bank):
    while True:
        with bank.transaction():
            if one(bank, 'SELECT serving_v2.reverse_page() AS n')['n'] == 0:
                return


def transfer_proofs(source, bank, plan_id):
    # The caller owns the fenced completion transaction. These immutable proof
    # pages and the completion checkpoint still commit together. executemany
    # pipelines each bounded page instead of waiting for every individual row.
    cursor = -1
    with bank.cursor() as writer:
        while True:
            rows = source.execute('SELECT * FROM shadow_v2.acceptance_events WHERE plan_id=%s AND cursor>%s ORDER BY cursor LIMIT %s',
                                  (plan_id,cursor,MAX_PAGE)).fetchall()
            if not rows:
                break
            writer.executemany('INSERT INTO shadow_v2.acceptance_events VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                               [tuple(row[k] for k in ('plan_id','cursor','kind','txid','block_hash')) for row in rows])
            cursor = rows[-1]['cursor']
        ordinal = -1
        while True:
            rows = source.execute(f"SELECT * FROM (SELECT p.*,sum(octet_length(evidence::text)+256) OVER(ORDER BY ordinal) AS bytes FROM (SELECT s.plan_id,s.ordinal,s.kind,s.evidence FROM shadow_v2.steps s WHERE s.plan_id=%s AND s.ordinal>%s AND s.kind='apply' AND EXISTS(SELECT 1 FROM public.covenants c WHERE {GENESIS_MATCH}) ORDER BY s.ordinal LIMIT %s) p) bounded WHERE bytes<=16777216 ORDER BY ordinal",
                                  (plan_id,ordinal,MAX_PAGE)).fetchall()
            if not rows:
                require(not source.execute(f"SELECT 1 FROM shadow_v2.steps s WHERE s.plan_id=%s AND s.ordinal>%s AND s.kind='apply' AND EXISTS(SELECT 1 FROM public.covenants c WHERE {GENESIS_MATCH}) LIMIT 1",
                                           (plan_id,ordinal)).fetchone(), 'genesis proof exceeds page byte budget')
                break
            writer.executemany('INSERT INTO shadow_v2.steps VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                               [(r['plan_id'],r['ordinal'],r['kind'],Jsonb(r['evidence'])) for r in rows])
            ordinal = rows[-1]['ordinal']


def require_retained_undo(source, sequence):
    installed=one(source,"SELECT to_regclass('shadow_v2.undo_retention') IS NOT NULL AS installed")['installed']
    if installed:
        floor=one(source,'SELECT floor_sequence FROM shadow_v2.undo_retention WHERE singleton')['floor_sequence']
        require(sequence>=floor,'serving bank crosses undo recovery floor; restore a verified base')


def apply_completion(source, bank, completed, fk_impact=None):
    state = one(bank, 'SELECT * FROM serving_v2.bank')
    require_retained_undo(source,state['sequence'])
    require(bytes(state['checkpoint_hash']) == bytes(completed['base_hash']), 'bank checkpoint continuity mismatch')
    require(state['decoder_revision'] == completed['decoder_revision'], 'decoder mismatch')
    cursor = state['delta_cursor']
    while True:
        rows = source.execute('SELECT * FROM (SELECT u.*,sum(coalesce(octet_length(before_row::text),0)+coalesce(octet_length(after_row::text),0)+256) OVER(ORDER BY id) AS bytes FROM (SELECT * FROM shadow_v2.undo WHERE plan_id=%s AND id>%s AND id<=%s ORDER BY id LIMIT %s) u) bounded WHERE bytes<=16777216 ORDER BY id',
                              (completed['plan_id'],cursor,completed['undo_end'],MAX_PAGE)).fetchall()
        if not rows:
            require(completed['undo_end']==0 or cursor==completed['undo_end'], 'canonical delta stream incomplete or row exceeds byte budget')
            break
        with bank.transaction():
            committed = bank.execute('SELECT serving_v2.apply_page(%s) AS cursor', (Jsonb([
                {key:row[key] for key in ('id','table_name','before_row','after_row')}
                for row in rows]),)).fetchone()['cursor']
        cursor = committed
        if fk_impact is not None:
            for row in rows:
                fk_impact.observe(row['table_name'],row['before_row'],row['after_row'])
    with bank.transaction():
        fence_bank(bank)
        # Preserve acceptance coverage and the exact genesis bodies used by API
        # completeness proofs. Transport history stays solely in canonical storage.
        transfer_proofs(source,bank,completed['plan_id'])
        bank.execute('UPDATE serving_v2.bank SET sequence=%s,revision=%s,reorg_epoch=%s,checkpoint_hash=%s',
                     (completed['sequence'],completed['revision'],completed['reorg_epoch'],completed['target_hash']))
        metadata(bank,completed['metadata'],completed['sequence'])


def verify_constraints(bank, fk_impact=None):
    # Replica application suppresses cascades because those effects are already
    # journalled. Revalidate affected FKs, or every FK without a complete proof
    # from an acknowledged verified baseline. convalidated alone is not proof.
    with bank.transaction():
        fence_bank(bank)
        rows = foreign_keys.catalog(bank)
        foreign_keys.lock_relations(bank,rows)
        rows = foreign_keys.catalog(bank)
        total = len(rows)
        if fk_impact is not None:
            rows = fk_impact.required(bank,rows)
        print(json.dumps({'stage':'constraint_scope','total':total,'full_validation':len(rows),
                          'proof_complete':fk_impact.complete if fk_impact else False,
                          'events':fk_impact.events if fk_impact else None}), flush=True)
        for row in rows:
            table = sql.Identifier(row['child_schema'],row['child_table'])
            bank.execute(sql.SQL('ALTER TABLE {} DROP CONSTRAINT {}').format(table,sql.Identifier(row['conname'])))
            bank.execute(sql.SQL('ALTER TABLE {} ADD CONSTRAINT {} {} NOT VALID').format(table,sql.Identifier(row['conname']),sql.SQL(row['definition'].removesuffix(' NOT VALID'))))
            bank.execute(sql.SQL('ALTER TABLE {} VALIDATE CONSTRAINT {}').format(table,sql.Identifier(row['conname'])))


class SupersededTarget(Exception):
    """The node invalidated an unpublished target; canonical progress is retained."""


def eligible_target(source):
    # One statement binds the candidate completion to the current reorg epoch.
    # Publication still rechecks under REORG_LOCK after all bank validation.
    return source.execute('SELECT c.* FROM shadow_v2.completions c CROSS JOIN shadow_v2.serving s WHERE NOT s.invalidation_pending AND c.reorg_epoch=s.reorg_epoch ORDER BY c.sequence DESC LIMIT 1').fetchone()


def can_keep_projection(source, bank, state, target):
    # Undo stays intact. Reserve half of the bank's database-enforced budget
    # for the next refresh; unmigrated banks retain their 128 MiB limit.
    if state['sequence'] <= 0 or state['building'] or not state['verified'] or state['projection_bytes'] >= state.get('projection_limit_bytes', 134217728)//2:
        return False
    require_retained_undo(source,state['sequence'])
    # A sealed bank can still have failed final publication. Require the exact
    # last successful acknowledgement, not its local verified flag alone.
    acknowledged = source.execute('SELECT 1 FROM shadow_v2.bank_progress WHERE bank=%s AND sequence=%s AND revision=%s AND checkpoint_hash=%s AND reorg_epoch=%s',
                                  (state['bank'],state['sequence'],state['revision'],state['checkpoint_hash'],state['reorg_epoch'])).fetchone()
    if acknowledged is None:
        return False
    if state['reorg_epoch'] != target['reorg_epoch']:
        # Header-only reorgs can leave protocol projections untouched. Inspect
        # the ENTIRE frozen bank-to-target interval, including captured cascades.
        # Any protocol, dirty, or unknown table requires full reversal. All
        # projectors still run, refreshing header-derived scores/time windows.
        header_tables = ['blocks', 'rest_replay_removed_blocks', 'snapshot_claim_history_revision']
        changed_protocol = one(source, 'SELECT EXISTS(SELECT 1 FROM shadow_v2.completions c JOIN shadow_v2.undo u ON u.plan_id=c.plan_id AND u.id<=c.undo_end WHERE c.sequence>%s AND c.sequence<=%s AND NOT (u.table_name=ANY(%s))) AS changed',
                               (state['sequence'],target['sequence'],header_tables))['changed']
        if changed_protocol:
            return False
    tables = [row['table_name'] for row in bank.execute('SELECT DISTINCT table_name FROM serving_v2.projection_undo')]
    overlap = one(source, 'SELECT EXISTS(SELECT 1 FROM shadow_v2.completions c JOIN shadow_v2.undo u ON u.plan_id=c.plan_id AND u.id<=c.undo_end WHERE c.sequence>%s AND c.sequence<=%s AND u.table_name=ANY(%s)) AS overlap',
                  (state['sequence'],target['sequence'],tables))['overlap']
    return not overlap


def build_once(source, bank_envs, binary):
    cycle_started = time.monotonic()
    require(identity(source)['format_version'] == 2, 'wrong canonical format')
    require(one(source,'SELECT pg_try_advisory_lock(%s) AS locked',(BUILDER_LOCK,))['locked'], 'another serving builder owns the network')
    label = None
    try:
        selected = one(source, 'SELECT * FROM shadow_v2.serving')
        label = 'b' if selected['bank'] == 'a' else 'a'
        source.execute('SELECT pg_advisory_lock(%s)', (BANK_LOCKS[label],))
        target = eligible_target(source)
        if target is None or target['sequence'] <= selected['sequence']:
            return False
        env = bank_envs[0 if label == 'a' else 1]
        with connect(env) as bank:
            state = one(bank, 'SELECT * FROM serving_v2.bank')
            require_retained_undo(source,state['sequence'])
            require(state['bank'] == label and state['instance_id'] == identity(source)['instance_id'], 'bank identity mismatch')
            require(state['sequence'] <= target['sequence'], 'bank ahead of canonical completion')
            with stage('reuse_check', bank=label, sequence=state['sequence']):
                keep_projection = can_keep_projection(source,bank,state,target)
            print(json.dumps({'stage':'reuse_decision','bank':label,'reuse':keep_projection,
                              'projection_bytes':state['projection_bytes'],
                              'projection_limit_bytes':state.get('projection_limit_bytes',134217728)}), flush=True)
            fk_impact = foreign_keys.Impact(foreign_keys.catalog(bank)) if keep_projection else None
            projection_cursor = one(bank,'SELECT coalesce(max(id),0) AS cursor FROM serving_v2.projection_undo')['cursor'] if keep_projection else 0
            epoch = one(bank, 'UPDATE serving_v2.bank SET building=true,verified=false,capture_projection=false,build_epoch=build_epoch+1 RETURNING build_epoch')['build_epoch']
            bank.execute("SELECT set_config('serving_v2.epoch',%s,false)",(str(epoch),))
            bank.execute('SELECT serving_v2.prepare_metadata()')
            if keep_projection:
                # The disjointness proof covers this exact frozen target only.
                print(json.dumps({'stage':'retained_projection','bank':label,'sequence':state['sequence'],
                                  'target':target['sequence'],'projection_bytes':state['projection_bytes']}), flush=True)
            else:
                with stage('reverse_projection', bank=label, sequence=state['sequence']):
                    reverse_projection(bank)
                # Reversal can be slow. Do not spend that time aging the target.
                target = eligible_target(source)
                if target is None:
                    raise SupersededTarget('reorg invalidation pending after reversal')
            require(state['sequence'] <= target['sequence'], 'bank ahead of canonical completion')
            with stage('canonical_transfer', bank=label, sequence=target['sequence']):
                while True:
                    current = one(bank, 'SELECT sequence FROM serving_v2.bank')['sequence']
                    completed = source.execute('SELECT * FROM shadow_v2.completions WHERE sequence>%s AND sequence<=%s ORDER BY sequence LIMIT 1', (current,target['sequence'])).fetchone()
                    if completed is None:
                        break
                    apply_completion(source,bank,completed,fk_impact)
            set_capture(bank,True)
            environment = dict(os.environ, SHADOW_DATABASE_URL=os.environ[env], SERVING_BUILD_EPOCH=str(epoch))
            with stage('projections', bank=label, sequence=target['sequence']):
                subprocess.run([binary,'--instance-id',str(state['instance_id']),'project-serving'], env=environment, check=True, timeout=300)
            set_capture(bank,False)
            projection = one(bank, "SELECT count(*)=6 AND bool_and(last_dirty_id >= (SELECT coalesce(max(id),0) FROM kcc20_projection_dirty)) AS complete FROM kcc20_projection_state WHERE name IN ('activity_feed','owner_orders','market','token_page','owner_portfolio_assets','owner_action_history')")
            require(projection['complete'], 'required projection watermark missing or stale')
            require(one(bank, 'SELECT ready FROM kcc20_owner_action_backfill WHERE singleton')['ready'], 'owner history backfill incomplete')
            require(not one(bank, "SELECT EXISTS(SELECT 1 FROM covenant_utxos u JOIN blocks b ON b.hash=u.created_block WHERE u.status='active' AND (u.spent_block IS NOT NULL OR u.spent_by_txid IS NOT NULL OR NOT b.is_chain_block)) AS invalid")['invalid'], 'active UTXO invariant failed')
            with stage('constraint_verification', bank=label, sequence=target['sequence']):
                if fk_impact is not None:
                    foreign_keys.capture_projection_effects(bank,fk_impact,projection_cursor)
                verify_constraints(bank,fk_impact)
            state = one(bank, 'SELECT * FROM serving_v2.bank')
            require(state['sequence'] == target['sequence'] and state['revision'] == target['revision']
                    and bytes(state['checkpoint_hash']) == bytes(target['target_hash']), 'projection target changed')
            checkpoint = one(bank,'SELECT timestamp_ms FROM blocks WHERE hash=%s AND is_chain_block',(target['target_hash'],))['timestamp_ms']
            with bank.transaction():
                fence_bank(bank)
                bank.execute('UPDATE serving_v2.bank SET building=false,verified=true')
            with source.transaction():
                # This SHARE lock orders publication against reorg invalidation.
                source.execute('SELECT pg_advisory_xact_lock_shared(%s)', (REORG_LOCK,))
                current = one(source,'SELECT * FROM shadow_v2.serving FOR UPDATE')
                if current['invalidation_pending'] or current['reorg_epoch'] != target['reorg_epoch']:
                    raise SupersededTarget('reorg invalidated projection target')
                require(current['bank'] != label, 'cannot rewrite published bank')
                source.execute('UPDATE shadow_v2.bank_progress SET sequence=%s,revision=%s,checkpoint_hash=%s,reorg_epoch=%s WHERE bank=%s',
                               (target['sequence'],target['revision'],target['target_hash'],target['reorg_epoch'],label))
                source.execute('UPDATE shadow_v2.serving SET bank=%s,sequence=%s,generation=%s,ready=true,checkpoint_hash=%s,checkpoint_score=%s,checkpoint_ms=%s,verified_at=clock_timestamp()',
                               (label,target['sequence'],target['sequence'],target['target_hash'],target['target_score'],checkpoint))
            print(json.dumps({'stage':'publication_cycle','bank':label,'sequence':target['sequence'],
                              'elapsed_ms':round((time.monotonic()-cycle_started)*1000),
                              'checkpoint_age_ms':round(time.time()*1000-checkpoint),
                              'reused_projection':keep_projection,'succeeded':True}), flush=True)
            return True
    except SupersededTarget as error:
        print(json.dumps({'stage':'projection_superseded','bank':label,'reason':str(error)}), flush=True)
        return False
    finally:
        if label is not None:
            source.execute('SELECT pg_advisory_unlock(%s)', (BANK_LOCKS[label],))
        source.execute('SELECT pg_advisory_unlock(%s)', (BUILDER_LOCK,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['seed','migrate','run'])
    parser.add_argument('--source-env', default='SHADOW_DATABASE_URL')
    parser.add_argument('--bank-a-env', default='SERVING_A_DATABASE_URL')
    parser.add_argument('--bank-b-env', default='SERVING_B_DATABASE_URL')
    parser.add_argument('--binary', default='tn10-shadow-indexer')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--recovery-base',action='store_true',help='Seed empty banks from a drained, fenced recovery checkpoint')
    args = parser.parse_args()
    banks = (args.bank_a_env,args.bank_b_env)
    if args.command == 'seed':
        seed(args.source_env,banks,recovery=args.recovery_base)
        return
    if args.command == 'migrate':
        migrate(args.source_env,banks)
        return
    while True:
        with connect(args.source_env) as source:
            build_once(source,banks,args.binary)
        if args.once:
            return
        time.sleep(0.1)


if __name__ == '__main__':
    main()
