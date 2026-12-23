#!/usr/bin/env python3
"""Explicit repair of an audited, configuration-only serving replay discontinuity."""
import argparse
import json
from psycopg.types.json import Jsonb
from serving import BANK_LOCKS, BUILDER_LOCK, connect, identity, one, require

TABLE = 'indexer_deferred_decode_capacity'


def repair(source, bank, expected_instance, old_limit, new_limit, expected_bank):
    require(new_limit > old_limit > 0, 'only an explicitly approved capacity increase is supported')
    require(one(source, 'SELECT pg_try_advisory_lock(%s) AS locked', (BUILDER_LOCK,))['locked'], 'serving builder is active')
    label = None
    try:
        origin = identity(source)
        require(str(origin['instance_id']) == expected_instance and origin['network'] == 'testnet-10' and origin['format_version'] == 2, 'wrong DEV source')
        state = one(bank, 'SELECT * FROM serving_v2.bank')
        require(state['bank'] == expected_bank, 'requested bank does not match connection')
        label = state['bank']
        require(one(source, 'SELECT pg_try_advisory_lock(%s) AS locked', (BANK_LOCKS[label],))['locked'], 'bank is busy')
        require(one(source, 'SELECT bank FROM shadow_v2.serving')['bank'] != label, 'selected bank cannot be changed')
        require(str(state['instance_id']) == expected_instance and state['network'] == 'testnet-10', 'wrong bank identity')
        require(one(source, 'SELECT byte_limit FROM public.indexer_deferred_decode_capacity')['byte_limit'] == new_limit, 'source capacity changed')
        # Only the immediate retained completion is eligible. No cursor jumps,
        # unbounded searches or invented before-images are permitted.
        event = source.execute("SELECT u.id,u.before_row FROM shadow_v2.undo u WHERE u.plan_id=(SELECT plan_id FROM shadow_v2.completions WHERE sequence>%s ORDER BY sequence LIMIT 1) AND u.id>%s AND u.table_name=%s ORDER BY u.id LIMIT 1", (state['sequence'], state['delta_cursor'], TABLE)).fetchone()
        require(event is not None, 'no immediate retained capacity event')
        with bank.transaction():
            locked = one(bank, 'SELECT * FROM serving_v2.bank FOR UPDATE NOWAIT')
            require(locked == state, 'bank changed during inspection')
            require(state['building'] and not state['verified'] and not state['capture_projection'] and state['projection_bytes'] == 0, 'bank must be unsealed with projections reversed')
            actual = one(bank, 'SELECT to_jsonb(c) AS value FROM public.indexer_deferred_decode_capacity c FOR UPDATE')['value']
            expected = event['before_row']
            require(isinstance(expected, dict) and actual['byte_limit'] == old_limit and expected.get('byte_limit') == new_limit, 'unexpected capacity transition')
            require({k:v for k,v in actual.items() if k != 'byte_limit'} == {k:v for k,v in expected.items() if k != 'byte_limit'}, 'accounting differs; configuration repair cannot repair data')
            bank.execute("SELECT set_config('serving_v2.epoch',%s,true)", (str(state['build_epoch']),))
            bank.execute('SELECT serving_v2.apply_row(%s,%s,%s)', (TABLE, Jsonb(actual), Jsonb(expected)))
            require(one(bank, 'SELECT * FROM serving_v2.bank') == state, 'repair changed replay position')
            require(one(bank, 'SELECT to_jsonb(c) AS value FROM public.indexer_deferred_decode_capacity c')['value'] == expected, 'capacity update failed')
        return {'bank':label, 'instance':expected_instance, 'nextDeltaId':event['id'], 'sequence':state['sequence'], 'deltaCursor':state['delta_cursor'], 'before':actual, 'after':expected}
    finally:
        if label is not None:
            source.execute('SELECT pg_advisory_unlock(%s)', (BANK_LOCKS[label],))
        source.execute('SELECT pg_advisory_unlock(%s)', (BUILDER_LOCK,))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bank', choices=['a','b'], required=True)
    p.add_argument('--expected-instance', required=True)
    p.add_argument('--old-limit', type=int, required=True)
    p.add_argument('--new-limit', type=int, required=True)
    args=p.parse_args()
    with connect('SHADOW_DATABASE_URL') as source, connect('SERVING_'+args.bank.upper()+'_DATABASE_URL') as bank:
        print(json.dumps(repair(source,bank,args.expected_instance,args.old_limit,args.new_limit,args.bank)))


if __name__ == '__main__':
    main()
