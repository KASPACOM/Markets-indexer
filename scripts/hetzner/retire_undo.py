#!/usr/bin/env python3
"""Bounded retirement of consumed undo; semantic mode retains relevance pins."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
import stat
import psycopg
from psycopg.types.json import Jsonb

MAX_BYTES = 8*1024*1024


def artifacts(directory, receipt_path):
    paths=[Path(directory)/'manifest.json',Path(directory)/'database.dump',
           Path(directory)/'active-utxos.copy',Path(receipt_path)]
    result={}
    for path in paths:
        resolved=path.resolve(strict=True); info=resolved.stat()
        if not stat.S_ISREG(info.st_mode): raise ValueError('recovery artifact must be a regular file')
        result[str(resolved)]={'device':info.st_dev,'inode':info.st_ino,'size':info.st_size,'mtime_ns':info.st_mtime_ns}
    return result


def check_local_artifacts(connection, base):
    row=connection.execute('SELECT local_artifacts FROM shadow_v2.recovery_bases WHERE manifest_sha256=%s',(base,)).fetchone()
    if row is None: raise ValueError('verified recovery base missing')
    for name,expected in row[0].items():
        info=Path(name).stat()
        if {'device':info.st_dev,'inode':info.st_ino,'size':info.st_size,'mtime_ns':info.st_mtime_ns}!=expected:
            raise ValueError('verified local recovery artifact changed')
    if len(row[0])!=4: raise ValueError('recovery artifact inventory incomplete')


def sync_artifacts(inventory):
    # Checksums and a restore can read dirty filesystem cache. Flush the files
    # and their directory entries before a committed DB record permits deletion.
    directories=set()
    for name in inventory:
        path=Path(name)
        with path.open('rb') as f: os.fsync(f.fileno())
        directories.update(path.parents)
    for directory in sorted(directories,key=lambda p:len(p.parts),reverse=True):
        fd=os.open(directory,os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)


def verified_base(directory, receipt_path):
    directory = Path(directory)
    raw = (directory/'manifest.json').read_bytes()
    manifest = json.loads(raw)
    receipt = json.loads(Path(receipt_path).read_text())
    sha = hashlib.sha256(raw).hexdigest()
    if manifest.get('format') != 'tn10-split-recovery-base/1' or receipt.get('format') != 'tn10-split-restore-receipt/1':
        raise ValueError('unsupported recovery base or receipt')
    state = manifest['state']
    expected = {'manifest_sha256':sha, 'instance_id':state['identity']['instance_id'],
                'completion_sequence':state['completion_sequence'], 'revision':state['control']['revision'],
                'decoder_revision':manifest['decoder_revision'], 'source_history_used':False}
    if any(receipt.get(k) != v for k,v in expected.items()):
        raise ValueError('restore receipt does not match recovery base')
    # Recheck both restoration inputs after the receipt was issued. A damaged
    # UTXO export makes the base unrestorable even when the full dump is intact.
    # Hashing happens before registration takes the canonical writer lock.
    for filename,expected_hash,label in (
        ('active-utxos.copy',manifest['active_utxos']['sha256'],'UTXO snapshot'),
        ('database.dump',manifest['database_sha256'],'dump'),
    ):
        h=hashlib.sha256()
        with (directory/filename).open('rb') as f:
            for chunk in iter(lambda:f.read(1024*1024),b''): h.update(chunk)
        if h.hexdigest()!=expected_hash:
            raise ValueError('verified base '+label+' changed')
    return sha, manifest, receipt


def register(connection, directory, receipt_path):
    inventory=artifacts(directory,receipt_path)
    sha, manifest, receipt = verified_base(directory, receipt_path)
    sync_artifacts(inventory)
    if inventory!=artifacts(directory,receipt_path): raise ValueError('recovery artifacts changed during validation')
    state = manifest['state']
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout='250ms'; SET LOCAL statement_timeout='2s'")
        c=connection.execute("SELECT i.instance_id::text,c.seed_manifest->>'decoder_revision',c.revision FROM shadow_v2.control c CROSS JOIN shadow_v2.identity i WHERE c.singleton FOR UPDATE OF c").fetchone()
        if c[0]!=receipt['instance_id'] or c[1]!=receipt['decoder_revision'] or c[2]<receipt['revision']:
            raise ValueError('recovery base does not match canonical instance')
        if receipt['completion_sequence']:
            completion=connection.execute('SELECT plan_id,target_hash,target_score FROM shadow_v2.completions WHERE sequence=%s',(receipt['completion_sequence'],)).fetchone()
            control=state['control']
            if not completion or (completion[0], '\\x'+bytes(completion[1]).hex(), completion[2]) != (control['completed_plan'], control['checkpoint_hash'], control['checkpoint_score']):
                raise ValueError('recovery base completion mismatch')
        connection.execute('INSERT INTO shadow_v2.recovery_bases(manifest_sha256,instance_id,decoder_revision,completion_sequence,revision,restore_receipt,local_artifacts) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                           (sha,receipt['instance_id'],receipt['decoder_revision'],receipt['completion_sequence'],receipt['revision'],Jsonb(receipt),Jsonb(inventory)))
    return sha


def frontier_cursor(connection, base):
    # Scheduling hint only. The deletion transaction rechecks every proof.
    # Revisit remaining rows of the last retired completion before its successor.
    # Existing (plan_id,cursor,id) and sequence indexes bound this lookup.
    with connection.transaction():
        connection.execute("SET LOCAL statement_timeout='2s'")
        saved=connection.execute('SELECT cursor FROM shadow_v2.worker_watermarks WHERE worker=%s',
                                 ('undo_retention_frontier:'+base,)).fetchone()
        if saved and saved[0]>0: return saved[0]
        row=connection.execute('''SELECT coalesce(u.id-1,x.undo_end)
            FROM shadow_v2.undo_retention r
            JOIN shadow_v2.completions x ON x.sequence=r.floor_sequence
            LEFT JOIN LATERAL (
                SELECT id FROM shadow_v2.undo WHERE plan_id=x.plan_id
                ORDER BY cursor,id LIMIT 1
            ) u ON true WHERE r.singleton''').fetchone()
        return row[0] if row else None


def retire(connection, base, *, limit=128, apply=False, semantic=False, after_id=None):
    if not 1<=limit<=128: raise ValueError('row limit must be 1..128')
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout='250ms'; SET LOCAL statement_timeout='2s'")
        control=connection.execute('SELECT active_plan,epoch,retained_bytes FROM shadow_v2.control WHERE singleton FOR UPDATE').fetchone()
        meta=connection.execute('SELECT floor_sequence,scan_id FROM shadow_v2.undo_retention WHERE singleton FOR UPDATE').fetchone()
        proof=connection.execute("SELECT b.completion_sequence FROM shadow_v2.recovery_bases b,shadow_v2.identity i,shadow_v2.control c WHERE b.manifest_sha256=%s AND b.instance_id=i.instance_id AND i.format_version=2 AND b.decoder_revision=c.seed_manifest->>'decoder_revision'",(base,)).fetchone()
        if proof is None: raise ValueError('verified recovery base missing')
        scan=meta[1] if after_id is None else after_id
        if not isinstance(scan,int) or isinstance(scan,bool) or scan<0: raise ValueError('scan cursor must be non-negative')
        # Read a bounded PK page before eligibility joins. No scan through all
        # old plans while holding the canonical fence, even if none are eligible.
        rows=connection.execute('''WITH page AS MATERIALIZED (
            SELECT id,plan_id,table_name,coalesce(octet_length(before_row::text),0)+coalesce(octet_length(after_row::text),0)+256 AS bytes
            FROM shadow_v2.undo WHERE id>%s ORDER BY id LIMIT %s)
            SELECT u.id,u.bytes,x.sequence,
              (u.table_name='blocks' OR %s) AND p.status='completed' AND p.id IS DISTINCT FROM %s
              AND p.created_at<clock_timestamp()-interval '7 days'
              AND x.completed_at<clock_timestamp()-interval '7 days' AND u.id<=x.undo_end
              AND x.sequence<=%s AS eligible,
              x.completed_at IS NOT NULL AND (
                p.created_at>=clock_timestamp()-interval '7 days'
                OR x.completed_at>=clock_timestamp()-interval '7 days') AS too_young
            FROM page u JOIN shadow_v2.plans p ON p.id=u.plan_id
            LEFT JOIN shadow_v2.completions x ON x.plan_id=p.id ORDER BY u.id''',
            (scan,limit,semantic,control[0],proof[0])).fetchall()
        eligible=[]; charged=0
        acknowledged=connection.execute('''SELECT count(*),min(p.sequence) FROM shadow_v2.bank_progress p
            JOIN shadow_v2.completions x ON x.sequence=p.sequence
            WHERE p.bank IN ('a','b') AND p.revision=x.revision AND p.checkpoint_hash=x.target_hash AND p.reorg_epoch=x.reorg_epoch''').fetchone()
        last=scan
        for identifier,size,sequence,ok,_too_young in rows:
            if ok and acknowledged[0]==2 and sequence<=acknowledged[1]:
                if charged+size>MAX_BYTES: break
                eligible.append((identifier,sequence));charged+=size
            last=identifier
        waiting_age=after_id is not None and bool(rows) and not eligible and all(row[4] for row in rows)
        next_cursor=scan if waiting_age else (last if rows else 0)
        result={'status':'dry_run','inspected':len(rows),'eligible':len(eligible),'eligible_bytes':charged,'retired':0,
                'next_scan_id':next_cursor,'priority_waiting_age':waiting_age,'scan_source':'global' if after_id is None else 'frontier'}
        if not apply: return result
        if after_id is None:
            connection.execute('UPDATE shadow_v2.undo_retention SET scan_id=%s WHERE singleton',(last if rows else 0,))
        else:
            # Persist priority progress even on pages with no eligible/net-saving
            # rows. Keep this in the same commit as any deletion and accounting.
            connection.execute('''INSERT INTO shadow_v2.worker_watermarks(worker,cursor)
                VALUES(%s,%s) ON CONFLICT(worker) DO UPDATE
                SET cursor=EXCLUDED.cursor,updated_at=clock_timestamp()''',
                ('undo_retention_frontier:'+base,next_cursor))
        if not eligible: return dict(result,status='applied',reclaimed_bytes=0)
        if charged>control[2]: raise ValueError('retained-byte accounting mismatch')
        pins_bytes=0
        if semantic:
            proposed_pin_bytes=connection.execute('''SELECT coalesce(sum(pg_column_size(ROW(plan_id,cursor,0::bigint))+256),0)
                FROM (SELECT DISTINCT u.plan_id,u.cursor FROM shadow_v2.undo u
                      WHERE id=ANY(%s) AND table_name<>'blocks' AND NOT EXISTS(
                          SELECT 1 FROM shadow_v2.semantic_evidence_pins p
                          WHERE p.plan_id=u.plan_id AND p.cursor=u.cursor)) pins''',([i for i,_ in eligible],)).fetchone()[0]
            if proposed_pin_bytes>=charged:
                # The scan cursor has advanced, but no evidence or pins changed.
                # A page with no net savings must not starve later larger rows.
                return dict(result,status='applied',reclaimed_bytes=0,skip_reason='pin_charge_exceeds_savings')
            # This fixed-width record charge includes the stored charge column.
            # Pins replace historical semantic-presence evidence, not source bodies.
            pins_bytes=int(connection.execute('''WITH inserted AS (
                INSERT INTO shadow_v2.semantic_evidence_pins(plan_id,cursor,logical_bytes)
                SELECT DISTINCT plan_id,cursor,pg_column_size(ROW(plan_id,cursor,0::bigint))+256
                FROM shadow_v2.undo WHERE id=ANY(%s) AND table_name<>'blocks'
                ON CONFLICT DO NOTHING RETURNING logical_bytes)
                SELECT coalesce(sum(logical_bytes),0) FROM inserted''',([i for i,_ in eligible],)).fetchone()[0])
            if pins_bytes!=proposed_pin_bytes:
                raise ValueError('semantic pin accounting changed')
            connection.execute("SELECT set_config('shadow_v2.retire_semantic_undo','on',true)")
        reclaimed=charged-pins_bytes
        floor=max(meta[0],max(s for _,s in eligible))
        connection.execute('UPDATE shadow_v2.undo_retention SET floor_sequence=%s WHERE singleton',(floor,))
        connection.execute("SELECT set_config('shadow_v2.retire_block_undo','on',true),set_config('shadow_v2.retire_base',%s,true)",(base,))
        deleted=connection.execute('''WITH removed AS (
            DELETE FROM shadow_v2.undo WHERE id=ANY(%s) RETURNING coalesce(octet_length(before_row::text),0)+coalesce(octet_length(after_row::text),0)+256 AS bytes)
            SELECT count(*),coalesce(sum(bytes),0) FROM removed''',([i for i,_ in eligible],)).fetchone()
        if deleted!=(len(eligible),charged): raise ValueError('retirement accounting changed')
        connection.execute('UPDATE shadow_v2.control SET retained_bytes=retained_bytes-%s WHERE singleton',(reclaimed,))
        connection.execute('UPDATE shadow_v2.undo_retention SET reclaimed_bytes=reclaimed_bytes+%s,retired_rows=retired_rows+%s WHERE singleton',(reclaimed,len(eligible)))
        connection.execute('INSERT INTO shadow_v2.undo_retirement_batches(manifest_sha256,floor_sequence,first_undo_id,last_undo_id,rows,reclaimed_bytes,owner_epoch,active_plan) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
                           (base,floor,eligible[0][0],eligible[-1][0],len(eligible),reclaimed,control[1],control[0]))
        return dict(result,status='applied',retired=len(eligible),reclaimed_bytes=reclaimed,pin_bytes=pins_bytes,deleted_undo_bytes=charged,floor_sequence=floor)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    p=sub.add_parser('register');p.add_argument('--base',required=True);p.add_argument('--receipt',required=True)
    p=sub.add_parser('run');p.add_argument('--base-key',required=True)
    p.add_argument('--semantic',action='store_true',help='Retire semantic undo only with permanent relevance pins');p.add_argument('--apply',action='store_true');p.add_argument('--batches',type=int,default=None)
    p.add_argument('--prioritize-frontier',action='store_true',help='Alternate frontier pages with the preserved full scan')
    args=parser.parse_args()
    if args.command=='run':
        if args.batches is None: args.batches=2 if args.prioritize_frontier else 1
        if args.prioritize_frontier and args.batches<2:
            parser.error('--prioritize-frontier requires at least two batches')
    with psycopg.connect(os.environ['SHADOW_DATABASE_URL'],autocommit=True) as c:
        if args.command=='register':
            print(json.dumps({'base_key':register(c,args.base,args.receipt)}));return
        if not 1<=args.batches<=64: raise ValueError('batches must be 1..64')
        started=time.monotonic()
        frontier=None
        frontier_enabled=args.prioritize_frontier
        if frontier_enabled:
            check_local_artifacts(c,args.base_key)
            try:
                frontier=frontier_cursor(c,args.base_key)
                frontier_enabled=frontier is not None
            except (psycopg.errors.LockNotAvailable,psycopg.errors.QueryCanceled):
                frontier_enabled=False
                print(json.dumps({'status':'priority_unavailable','retired':0}),flush=True)
        for batch in range(args.batches):
            if time.monotonic()-started>=10: break
            check_local_artifacts(c,args.base_key)
            try:
                # Global goes first: the priority lane cannot consume the whole
                # invocation deadline and starve older eligible rows.
                use_frontier=frontier_enabled and batch%2==1
                result=retire(c,args.base_key,apply=args.apply,semantic=args.semantic,
                              after_id=frontier if use_frontier else None)
            except (psycopg.errors.LockNotAvailable,psycopg.errors.QueryCanceled):
                print(json.dumps({'status':'yielded','retired':0}));break
            print(json.dumps(result),flush=True)
            if use_frontier:
                frontier=result['next_scan_id']
                if result['inspected']<128 or result['priority_waiting_age']:
                    frontier_enabled=False
            elif result['inspected']<128 and not frontier_enabled:
                break


if __name__=='__main__': main()
