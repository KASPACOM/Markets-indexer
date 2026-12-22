#!/usr/bin/env python3
"""Read-only Markets evidence inventory. No result authorizes deletion."""
import argparse
from collections import Counter
import json
import os
import re
import time

HASH = re.compile(r'^[0-9a-fA-F]{64}$')
P2PK = re.compile(r'^(?:0000)?20[0-9a-fA-F]{64}ac$')
SIGNATURE = re.compile(r'^41[0-9a-fA-F]{130}$')
NATIVE = '00' * 20
COINBASE = '01' + '00' * 19
from classification_parents import Parents


def classify(body, facts):
    """Conservative triage, not a consensus or dependency-closure proof."""
    if facts.get('semantic'):
        return 'relevant', 'stored_protocol_effect'
    if facts.get('pending'):
        return 'unknown', 'pending_decode'
    if not isinstance(body, dict):
        return 'unknown', 'invalid_body'
    outputs, inputs = body.get('outputs'), body.get('inputs')
    if not isinstance(outputs, list) or not isinstance(inputs, list):
        return 'unknown', 'missing_input_output_lists'
    if any(isinstance(o, dict) and (o.get('covenant') is not None or o.get('covenant_id') is not None)
           for o in outputs + inputs):
        return 'relevant', 'contract_binding'
    if body.get('_direct_sync') is True:
        return 'unknown', 'direct_sync'
    coinbase = body.get('subnetwork_id') == COINBASE
    if type(body.get('version')) is not int or body['version'] not in ((0, 1) if coinbase else (0,)):
        return 'unknown', 'unsupported_version'
    if not isinstance(body.get('transaction_id'), str) or not HASH.fullmatch(body['transaction_id']):
        return 'unknown', 'missing_transaction_identity'
    if body.get('is_accepted') is not True:
        return 'unknown', 'acceptance_unverified'
    if (not isinstance(body.get('accepting_block_hash'), str)
            or not HASH.fullmatch(body['accepting_block_hash'])
            or type(body.get('accepting_block_blue_score')) is not int
            or body['accepting_block_blue_score'] < 0
            or type(body.get('accepting_block_time')) is not int
            or body['accepting_block_time'] <= 0):
        return 'unknown', 'invalid_acceptance_coordinates'
    if coinbase:
        if inputs or not outputs or any(not isinstance(o, dict) or not isinstance(o.get('script_public_key'), str) or not P2PK.fullmatch(o['script_public_key']) for o in outputs):
            return 'unknown', 'non_plain_coinbase'
        return 'unrelated_candidate', 'coinbase_shape_requires_dependency_closure'
    if body.get('subnetwork_id') != NATIVE or body.get('payload') not in (None, ''):
        return 'unknown', 'subnetwork_or_payload'
    if not inputs or not outputs or any(not isinstance(x, dict) for x in inputs + outputs):
        return 'unknown', 'invalid_input_output_shape'
    for item in inputs:
        outpoint_hash, index = item.get('previous_outpoint_hash'), item.get('previous_outpoint_index')
        if (not isinstance(outpoint_hash, str) or not HASH.fullmatch(outpoint_hash)
                or type(index) not in (int, str)
                or not re.fullmatch(r'0|[1-9][0-9]{0,9}', str(index))
                or int(index) > 2147483647):
            return 'unknown', 'invalid_parent_outpoint'
    if any(not isinstance(o.get('script_public_key'), str) or not P2PK.fullmatch(o['script_public_key']) for o in outputs):
        return 'unknown', 'non_plain_output'
    if any(not isinstance(i.get('previous_outpoint_script'), str) or not P2PK.fullmatch(i['previous_outpoint_script']) for i in inputs):
        return 'unknown', 'missing_or_non_plain_parent_script'
    if any(not isinstance(i.get('signature_script'), str) or not SIGNATURE.fullmatch(i['signature_script']) for i in inputs):
        return 'unknown', 'non_plain_input_witness'
    return 'unrelated_candidate', 'plain_shape_requires_dependency_closure'


def collect(connection, *, limit=64, after=(0, -1), expected_instance=None,
            max_body_bytes=1024*1024, max_bytes=8*1024*1024, seconds=10, resolve_parents=False):
    if not 1 <= limit <= 256 or not 1 <= max_body_bytes <= 1024*1024 or not max_body_bytes <= max_bytes <= 16*1024*1024:
        raise ValueError('invalid record or byte budget')
    if not 1 <= seconds <= 30 or len(after) != 2 or after[0] < 0 or after[1] < -1:
        raise ValueError('invalid time budget or cursor')
    if after != (0, -1) and not expected_instance:
        raise ValueError('continuation requires expected instance identity')
    started = time.monotonic()
    counts, reasons = Counter(), Counter()
    logical_bytes, body_bytes, examined = 0, 0, 0
    next_cursor = after
    stop = 'page_complete'
    parents = Parents(connection, deadline=started+seconds)
    with connection.transaction():
        connection.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        connection.execute("SET LOCAL statement_timeout='2s'")
        connection.execute("SET LOCAL lock_timeout='250ms'")
        instance, network = connection.execute('SELECT instance_id::text,network FROM shadow_v2.identity').fetchone()
        if expected_instance is not None and instance != expected_instance:
            raise ValueError('dataset identity mismatch')
        # Bound the indexed step page before joining plans. Do not select bodies here.
        rows = connection.execute("WITH page AS MATERIALIZED (SELECT plan_id,ordinal,kind,octet_length(evidence::text) AS bytes FROM shadow_v2.steps WHERE (plan_id,ordinal)>(%s,%s) ORDER BY plan_id,ordinal LIMIT %s) SELECT s.*,p.status,p.created_at<clock_timestamp()-interval '7 days' AS old_enough FROM page s JOIN shadow_v2.plans p ON p.id=s.plan_id ORDER BY plan_id,ordinal", (*after, limit)).fetchall()
        pins_installed = connection.execute("SELECT to_regclass('shadow_v2.semantic_evidence_pins') IS NOT NULL").fetchone()[0]
        old_candidates = 0
        for plan, ordinal, kind, size, status, old_enough in rows:
            if time.monotonic()-started >= seconds:
                stop = 'time_budget'
                break
            if kind != 'apply':
                bucket, reason = 'unknown', 'non_apply_step'
            elif status != 'completed':
                bucket, reason = 'unknown', 'unfinished_plan'
            elif size > max_body_bytes:
                bucket, reason = 'unknown', 'body_exceeds_inspection_limit'
            elif body_bytes + parents.loaded_bytes + size > max_bytes:
                stop = 'byte_budget'
                break
            else:
                body = connection.execute('SELECT evidence FROM shadow_v2.steps WHERE plan_id=%s AND ordinal=%s', (plan, ordinal)).fetchone()[0]
                body_bytes += size
                txid = body.get('transaction_id') if isinstance(body, dict) else None
                txid = bytes.fromhex(txid) if isinstance(txid, str) and HASH.fullmatch(txid) else None
                semantic, pending = connection.execute("SELECT EXISTS(SELECT 1 FROM shadow_v2.undo WHERE plan_id=%s AND cursor=%s AND table_name<>'blocks') OR EXISTS(SELECT 1 FROM public.covenant_actions WHERE txid=%s) OR EXISTS(SELECT 1 FROM public.covenant_utxos WHERE txid=%s) OR EXISTS(SELECT 1 FROM public.covenants WHERE genesis_txid=%s), EXISTS(SELECT 1 FROM public.indexer_deferred_decodes WHERE txid=%s AND status='pending')", (plan, ordinal, txid, txid, txid, txid)).fetchone()
                if pins_installed and not semantic:
                    semantic = connection.execute('SELECT EXISTS(SELECT 1 FROM shadow_v2.semantic_evidence_pins WHERE plan_id=%s AND cursor=%s)', (plan,ordinal)).fetchone()[0]
                bucket, reason = classify(body, {'semantic': semantic, 'pending': pending})
                if resolve_parents and reason in ('missing_or_non_plain_parent_script', 'plain_shape_requires_dependency_closure'):
                    hydrated, failure = parents.hydrate(body, (plan, ordinal), max_bytes-body_bytes-parents.loaded_bytes, max_body_bytes)
                    if failure == 'parent_contract_binding':
                        bucket, reason = 'relevant', failure
                    elif failure:
                        bucket, reason = 'unknown', failure
                    else:
                        bucket, reason = classify(hydrated, {'semantic': semantic, 'pending': pending})

            counts[bucket] += 1
            reasons[reason] += 1
            logical_bytes += size
            examined += 1
            next_cursor = (plan, ordinal)
            if bucket == 'unrelated_candidate' and old_enough:
                old_candidates += 1
    return {'format': 'markets-classification-report/1', 'instance_id': instance,
            'network': network, 'read_only': True, 'deletion_authorized': False,
            'dependency_closure_checked': False, 'retirable_records': 0,
            'start_cursor': list(after), 'next_cursor': list(next_cursor),
            'examined_steps': examined, 'categories': dict(counts), 'reasons': dict(reasons),
            'candidates_older_than_seven_processing_days': old_candidates,
            'examined_logical_evidence_bytes': logical_bytes, 'loaded_body_bytes': body_bytes+parents.loaded_bytes,
            'parent_lookups': parents.lookups, 'parent_inputs_resolved': parents.resolved,
            'parent_lookup_enabled': resolve_parents,
            'stop_reason': stop, 'elapsed_seconds': round(time.monotonic()-started, 3)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--limit', type=int, default=64)
    parser.add_argument('--after-plan', type=int, default=0)
    parser.add_argument('--after-ordinal', type=int, default=-1)
    parser.add_argument('--expected-instance')
    parser.add_argument('--resolve-parents', action='store_true', help='Inspect at most 64 retained parents; still no deletion authority')
    args = parser.parse_args()
    import psycopg
    try:
        with psycopg.connect(os.environ['SHADOW_DATABASE_URL'], autocommit=True, connect_timeout=5) as connection:
            report = collect(connection, limit=args.limit, after=(args.after_plan,args.after_ordinal), expected_instance=args.expected_instance, resolve_parents=args.resolve_parents)
    except (psycopg.Error, ValueError) as error:
        # Connection errors can contain credentials. Emit only the class, never DSNs/bodies.
        raise SystemExit('classification report failed: '+type(error).__name__) from None
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
