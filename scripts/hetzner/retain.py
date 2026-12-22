#!/usr/bin/env python3
"""Bounded retirement of unrelated completed transport evidence, with replay fence."""
import argparse
import json
import os
from pathlib import Path
import re
import psycopg

PK = re.compile(r'^(?:0000)?(?:20[0-9a-f]{64}ac|21[0-9a-f]{66}ab)$')
COINBASE = '01' + '00' * 19
NATIVE = '00' * 20


def unrelated(body):
    """Unknown scripts/payloads/lineage stay retained, including undecoded data."""
    if not isinstance(body, dict) or body.get('_direct_sync') is True or body.get('version') != 0:
        return False
    outputs = body.get('outputs')
    inputs = body.get('inputs')
    if not isinstance(outputs, list) or not outputs or not isinstance(inputs, list):
        return False
    for output in outputs:
        if not isinstance(output, dict) or output.get('covenant') is not None or output.get('covenant_id') is not None:
            return False
        script = output.get('script_public_key')
        if not isinstance(script, str) or not PK.fullmatch(script):
            return False
    if body.get('subnetwork_id') == COINBASE:
        return not inputs
    if body.get('subnetwork_id') != NATIVE or body.get('payload') not in (None, '') or not inputs:
        return False
    # A missing previous-output script is not proof of an ordinary transfer.
    return all(isinstance(item, dict) and isinstance(item.get('previous_outpoint_script'), str)
               and PK.fullmatch(item['previous_outpoint_script']) for item in inputs)


def retire(connection, days=7, limit=128, apply=False):
    if not 7 <= days <= 3650 or not 1 <= limit <= 256:
        raise ValueError('retention days must be 7..3650 and batch limit 1..256')
    with connection.transaction():
        connection.execute("SET LOCAL statement_timeout='15s'")
        connection.execute("SET LOCAL lock_timeout='2s'")
        control = connection.execute('SELECT active_plan,owner_id,retained_bytes FROM shadow_v2.control FOR UPDATE').fetchone()
        if control[0] is not None or control[1] is not None:
            return {'status': 'busy', 'retired': 0}
        # Bounded by evidence row count and existing per-row 8 MiB limit. One row
        # at a time avoids accumulating a multi-gigabyte batch in Python memory.
        installed = connection.execute("SELECT to_regclass('shadow_v2.retention_floor') IS NOT NULL").fetchone()[0]
        if apply and not installed:
            connection.execute(Path(__file__).with_name('retention.sql').read_text())
            installed = True
        scan = connection.execute('SELECT scan_plan,scan_ordinal FROM shadow_v2.retention_floor').fetchone() if installed else (0,-1)
        rows = connection.execute("SELECT s.plan_id,s.ordinal,p.target_score FROM shadow_v2.steps s JOIN shadow_v2.plans p ON p.id=s.plan_id WHERE (s.plan_id,s.ordinal)>(%s,%s) AND p.status='completed' AND p.created_at<clock_timestamp()-make_interval(days=>%s) AND s.kind='apply' AND NOT EXISTS (SELECT 1 FROM shadow_v2.undo u WHERE u.plan_id=s.plan_id AND u.cursor=s.ordinal AND u.table_name<>'blocks') ORDER BY s.plan_id,s.ordinal LIMIT %s", (*scan,days,limit)).fetchall()
        pins_installed = connection.execute("SELECT to_regclass('shadow_v2.semantic_evidence_pins') IS NOT NULL").fetchone()[0]
        eligible=[]
        for plan, ordinal, score in rows:
            if pins_installed and connection.execute('SELECT EXISTS(SELECT 1 FROM shadow_v2.semantic_evidence_pins WHERE plan_id=%s AND cursor=%s)', (plan,ordinal)).fetchone()[0]:
                continue
            body=connection.execute('SELECT evidence FROM shadow_v2.steps WHERE plan_id=%s AND ordinal=%s',(plan,ordinal)).fetchone()[0]
            pinned = connection.execute("SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events a JOIN shadow_v2.steps repair ON repair.kind='funding_repair' AND repair.evidence @> jsonb_build_object('parents',jsonb_build_array(jsonb_build_object('transaction_id',encode(a.txid,'hex')))) WHERE a.plan_id=%s AND a.cursor=%s AND a.kind='accepted')", (plan,ordinal)).fetchone()[0]
            if unrelated(body) and not pinned: eligible.append((plan,ordinal,score))
        if not apply:
            return {'status':'dry_run','eligible':len(eligible),'inspected':len(rows),'retired':0}
        next_scan = rows[-1][:2] if rows else (0,-1)
        connection.execute('UPDATE shadow_v2.retention_floor SET scan_plan=%s,scan_ordinal=%s', next_scan)
        connection.execute("SET LOCAL shadow_v2.retire_unrelated='on'")
        reclaimed=0
        for plan,ordinal,score in eligible:
            # Boundary and deletions share the coordination lock and commit.
            connection.execute('UPDATE shadow_v2.retention_floor SET plan_id=greatest(plan_id,%s),blue_score=greatest(blue_score,%s),retired_steps=retired_steps+1,updated_at=clock_timestamp()', (plan,score))
            reclaimed += connection.execute("WITH removed AS (DELETE FROM shadow_v2.undo WHERE plan_id=%s AND cursor=%s AND table_name='blocks' RETURNING coalesce(octet_length(before_row::text),0)+coalesce(octet_length(after_row::text),0)+256 AS bytes) SELECT coalesce(sum(bytes),0) FROM removed",(plan,ordinal)).fetchone()[0]
            reclaimed += connection.execute('DELETE FROM shadow_v2.steps WHERE plan_id=%s AND ordinal=%s RETURNING octet_length(evidence::text)', (plan,ordinal)).fetchone()[0]
        if reclaimed > control[2]:
            raise ValueError('retained-byte accounting mismatch')
        connection.execute('UPDATE shadow_v2.control SET retained_bytes=retained_bytes-%s',(reclaimed,))
        connection.execute('UPDATE shadow_v2.retention_floor SET reclaimed_logical_bytes=reclaimed_logical_bytes+%s',(reclaimed,))
        return {'status':'applied','retired':len(eligible),'inspected':len(rows),'reclaimed_logical_bytes':reclaimed}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--days', type=int, default=7)
    parser.add_argument('--limit', type=int, default=128)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--batches', type=int, default=1)
    args=parser.parse_args()
    if not 1 <= args.batches <= 8: raise ValueError('batches must be 1..8')
    with psycopg.connect(os.environ['SHADOW_DATABASE_URL'],autocommit=True) as connection:
        for _ in range(args.batches if args.apply else 1):
            result=retire(connection,args.days,args.limit,args.apply)
            print(json.dumps(result),flush=True)
            if result.get('inspected',0)<args.limit: break


if __name__ == '__main__': main()
