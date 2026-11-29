#!/usr/bin/env python3
"""VPS-only, explicit import of one node-proven header into an isolated clone."""
import argparse
import json
import re
import subprocess
import sys
import time
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

import attest_clone as attestor

NODE = 'https://tn10-node.kaspa.com/rest'
GENESIS = 'f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def number(value):
    require(type(value) is int or isinstance(value, str) and value.isascii() and value.isdigit(), 'invalid header number')
    value = int(value)
    require(0 <= value < 2**63, 'header number out of range')
    return value


def block_hash(value):
    require(isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value), 'invalid block hash')
    return value


def fetch(path):
    # A subprocess deadline bounds slow streams as well as connection timeouts.
    result = subprocess.run([sys.executable, __file__, '_fetch', path],
                            capture_output=True, text=True, timeout=15, check=True)
    return json.loads(result.stdout)


def fetch_child(path):
    require(re.fullmatch(r'/info/network|/virtual-chain\?blueScoreGte=\d+&limit=10&resolveInputs=false|/blocks/[0-9a-f]{64}\?includeTransactions=false', path), 'unexpected node path')
    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            raise ValueError('node redirect rejected')
    opener = build_opener(ProxyHandler({}), NoRedirect())
    with opener.open(Request(NODE + path, headers={'Cache-Control': 'no-cache', 'Accept': 'application/json'}), timeout=10) as response:
        require(response.status == 200, 'node response not successful')
        data = response.read(2 * 1024 * 1024 + 1)
    require(len(data) <= 2 * 1024 * 1024, 'node response exceeds bound')
    def invalid(value):
        raise ValueError('non-finite node value: ' + value)
    value = json.loads(data, object_pairs_hook=attestor.unique_object, parse_constant=invalid)
    print(json.dumps(value))


def observe(score):
    require(fetch('/info/network')['networkName'] == 'kaspa-testnet-10', 'wrong node network')
    start = score // 10 * 10
    rows = fetch(f'/virtual-chain?blueScoreGte={start}&limit=10&resolveInputs=false')
    require(isinstance(rows, list) and 0 < len(rows) <= 10
            and all(start <= number(r['blue_score']) < start + 10 for r in rows)
            and len({number(r['blue_score']) for r in rows}) == len(rows), 'invalid canonical page')
    matches = [r for r in rows if number(r['blue_score']) == score]
    require(len(matches) == 1, 'exact canonical cursor unavailable')
    row = matches[0]
    require(number(row['blue_score']) == score, 'node cursor mismatch')
    hash_value = block_hash(row['hash'])
    raw = fetch(f'/blocks/{hash_value}?includeTransactions=false')
    header, verbose = raw['header'], raw['verboseData']
    require(verbose['isChainBlock'] is True and block_hash(verbose['hash']) == hash_value
            and number(header['blueScore']) == number(verbose['blueScore']) == score
            and number(header['timestamp']) == number(row['timestamp']), 'canonical header mismatch')
    parent = block_hash(verbose['selectedParentHash'])
    parents = [block_hash(h) for h in header['parents'][0]['parentHashes']]
    require(parent in parents and len(parents) == len(set(parents)), 'invalid selected parent')
    for field in ('hashMerkleRoot', 'acceptedIdMerkleRoot', 'utxoCommitment', 'pruningPoint'):
        block_hash(header[field])
    parent_raw = fetch(f'/blocks/{parent}?includeTransactions=false')
    ph, pv = parent_raw['header'], parent_raw['verboseData']
    require(block_hash(pv['hash']) == parent and pv['isChainBlock'] is True
            and number(ph['blueScore']) == number(pv['blueScore']) < score, 'invalid parent header')
    return {'hash': hash_value, 'score': score, 'timestamp_ms': number(header['timestamp']),
            'daa_score': number(header['daaScore']), 'parents': parents,
            'parent': {'hash': parent, 'score': number(ph['blueScore']), 'timestamp_ms': number(ph['timestamp'])},
            # Headers are stable; verbose children/tips may advance between reads.
            'header': header, 'parent_header': ph, 'node': NODE, 'network': 'testnet-10'}


def json_sql(value):
    return "convert_from(decode('" + json.dumps(value, allow_nan=False).encode().hex() + "','hex'),'UTF8')::jsonb"


def import_sql(identity, proof):
    expected, evidence = json_sql(identity), json_sql(proof)
    # One transaction holds every precondition through the header/evidence commit.
    return f"""BEGIN;
SET LOCAL statement_timeout='10s'; SET LOCAL lock_timeout='5s';
SELECT pg_advisory_xact_lock(724100281);
LOCK TABLE public.blocks IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE public.indexer_state, seed_bootstrap.identity IN SHARE MODE;
CREATE TEMP TABLE checkpoint_import AS SELECT {expected} AS identity, {evidence} AS proof;
DO $check$ DECLARE i jsonb; p jsonb; BEGIN
 SELECT identity,proof INTO i,p FROM checkpoint_import;
 IF NOT starts_with(current_database(),'markets_v2_') OR current_database()<>i->>'database'
    OR to_regnamespace('shadow_v2') IS NOT NULL
    OR (SELECT count(*) FROM seed_bootstrap.identity)<>1
    OR (SELECT metadata FROM seed_bootstrap.identity) IS DISTINCT FROM i
    OR (SELECT value FROM indexer_state WHERE key='chain_wrpc_live_cursor') IS DISTINCT FROM jsonb_build_object('blue_score',(p->>'score')::bigint)
    OR EXISTS(SELECT 1 FROM blocks WHERE blue_score >= (p->>'score')::bigint)
    OR EXISTS(SELECT 1 FROM blocks WHERE hash=decode(p->>'hash','hex'))
    OR NOT EXISTS(SELECT 1 FROM blocks WHERE hash=decode(p->'parent'->>'hash','hex')
                  AND blue_score=(p->'parent'->>'score')::bigint
                  AND timestamp_ms=(p->'parent'->>'timestamp_ms')::bigint AND is_chain_block)
 THEN RAISE EXCEPTION 'checkpoint import preconditions changed or not met'; END IF;
END $check$;
CREATE TABLE IF NOT EXISTS seed_bootstrap.checkpoint_supplements(
 hash bytea PRIMARY KEY, evidence jsonb NOT NULL, imported_at timestamptz NOT NULL DEFAULT now());
INSERT INTO blocks(hash,blue_score,daa_score,parent_hashes,timestamp_ms,is_chain_block,indexed_at_ms)
 SELECT decode(proof->>'hash','hex'),(proof->>'score')::bigint,(proof->>'daa_score')::bigint,
 ARRAY(SELECT decode(value,'hex') FROM jsonb_array_elements_text(proof->'parents')),
 (proof->>'timestamp_ms')::bigint,true,(extract(epoch FROM clock_timestamp())*1000)::bigint FROM checkpoint_import;
INSERT INTO seed_bootstrap.checkpoint_supplements(hash,evidence)
 SELECT decode(proof->>'hash','hex'),proof FROM checkpoint_import;
COMMIT;
"""


def main():
    if len(sys.argv) == 3 and sys.argv[1] == '_fetch':
        fetch_child(sys.argv[2]); return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--attestation', required=True)
    parser.add_argument('--signature', required=True)
    parser.add_argument('--apply', action='store_true', help='Insert the proven header; default only writes evidence to stdout')
    args = parser.parse_args()
    signed = attestor.load_capture(args.attestation, args.signature)['record']
    require(signed['format'] == 'markets-clone-attestation/1' and signed['account'] == attestor.ACCOUNT
            and 0 <= time.time() - signed['observed_at'] <= 86400, 'invalid or expired clone attestation')
    identity = signed['identity']
    require(identity['database'] == 'markets_v2_dev' and identity['network'] == 'testnet-10'
            and identity['genesis_hash'] == GENESIS, 'wrong clone identity')
    current = attestor.collect('markets-indexer-dev', 'markets-postgres-0', signed['evidence'].get('capture_confirmation'))
    require(all(current[key] == signed[key] for key in ('identity', 'postgres_system_id', 'pod_uid')), 'clone changed since attestation')
    cursor = json.loads(attestor.pg('markets-indexer-dev', 'markets-postgres-0', 'markets_seed_admin', 'markets_v2_dev',
                                    "SELECT value FROM indexer_state WHERE key='chain_wrpc_live_cursor'"))
    require(type(cursor.get('blue_score')) is int, 'invalid committed cursor')
    score = number(cursor['blue_score'])
    first, second = observe(score), observe(score)
    require(first == second, 'node checkpoint evidence changed')
    proof = {**first, 'observed_at': time.time(), 'clone_attestation': signed}
    if args.apply:
        subprocess.run(['kubectl', '--context', 'dev', '-n', 'markets-indexer-dev', 'exec', '-i',
                        'markets-postgres-0', '-c', 'postgres', '--', 'psql', '-X', '-v', 'ON_ERROR_STOP=1',
                        '-U', 'markets_seed_admin', '-d', 'markets_v2_dev'],
                       input=import_sql(identity, proof), text=True, capture_output=True, check=True, timeout=30)
    print(json.dumps({'applied': args.apply, 'proof': proof}, indent=2))


if __name__ == '__main__':
    main()
