#!/usr/bin/env python3
"""Merge independent observations into an unverified preservation inventory.

This program cannot create an import manifest, change a checkpoint, establish
spendability, or classify missing data as zero. Private evidence stays outside Git.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re

HEX = re.compile(r'^[0-9a-f]{64}$')
ID_KEYS = {'canonicalCovenantId', 'canonicalTokenId', 'tokenId', 'tokenIdHex',
           'utilityTokenId', 'rootId', 'wrapperId', 'marketId', 'covenantId',
           'covenantIdHex', 'token_id'}
ID_ARRAY_KEYS = {'supportedMarketIds', 'covenantIds', 'canonicalTokenIds'}
BACKEND_FILE_LIMIT = 256 * 1024 * 1024
SOURCE_FILE_LIMIT = 512 * 1024 * 1024
TARGET_NETWORK = 'testnet-10'
NETWORK_KEYS = ('network', 'networkId', 'network_id')
OUTPUT_FIELDS = ('covenantId', 'amount', 'scriptPublicKey', 'address', 'status', 'state')


def identifier(value):
    if not isinstance(value, str) or not HEX.fullmatch(value):
        raise ValueError('invalid lowercase 32-byte identifier')
    return value


def integer(value, maximum):
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ValueError('integer or decimal string required')
    if isinstance(value, str) and not re.fullmatch(r'0|[1-9][0-9]*', value):
        raise ValueError('noncanonical integer')
    result = int(value)
    if not 0 <= result <= maximum:
        raise ValueError('integer out of bounds')
    return result


def observed_network(record):
    """Retain unknown provenance; reject explicit foreign or malformed networks."""
    found = None
    for key in NETWORK_KEYS:
        value = record.get(key)
        if value is None:
            continue
        if not isinstance(value, str) or value != TARGET_NETWORK:
            raise ValueError('evidence network must be testnet-10; missing provenance stays unknown')
        found = value
    return found


def backend_ids(value, path='', inherited_network=None):
    if isinstance(value, dict):
        # Network scope follows the same object/array ancestry as the identity.
        # A child cannot lend its provenance to siblings or conceal a conflict.
        network = observed_network(value) or inherited_network
        for key, child in value.items():
            location = path + '/' + key
            if key in ID_KEYS and isinstance(child, str) and HEX.fullmatch(child):
                yield child, location, network
            if key in ID_ARRAY_KEYS and isinstance(child, list):
                for index, value in enumerate(child):
                    if isinstance(value, str) and HEX.fullmatch(value):
                        yield value, location + '/' + str(index), network
            yield from backend_ids(child, location, network)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from backend_ids(child, path + '/' + str(index), inherited_network)


def inventory(sources, backend):
    names = [s['source'] for s in sources]
    if not names or len(names) != len(set(names)):
        raise ValueError('unique named sources required')
    assets, outputs, observations = {}, {}, []
    orders = 0

    def asset(cid):
        identifier(cid)
        if cid not in assets:
            assets[cid] = {'covenantId': cid, 'disposition': 'needs-verification',
                           'dependencyClosureVerified': False, 'outputs': [],
                           'observedTemplates': [], 'evidence': [], 'backendReferences': [],
                           'dependencyReferences': [], 'referencedBy': []}
        return assets[cid]

    for source in sources:
        rows = source['rows']
        if len(rows) < 2 or rows[0].get('kind') != 'observation' or rows[-1].get('kind') != 'complete':
            raise ValueError('source is unidentified or lacks completion trailer')
        metadata = rows[0]['data']
        if not metadata.get('database') or not metadata.get('observedAt') or metadata.get('repeatableRead') is not True:
            raise ValueError('source needs dated repeatable-read provenance')
        if integer(rows[-1]['data'].get('rows'), 10_000_000) != len(rows) - 2:
            raise ValueError('source row count does not match trailer')
        source_network = observed_network(metadata)
        identities = []
        seen = set()
        declared_counts = None
        actual_counts = {'activeOutputs': 0, 'tokenSummaries': 0, 'openOrders': 0}
        for index, row in enumerate(rows[1:-1], 2):
            kind, data = row['kind'], row['data']
            reference = {'source': source['source'], 'line': index, 'kind': kind}
            if kind == 'output':
                actual_counts['activeOutputs'] += 1
                txid = identifier(data['txid'])
                vout = integer(data['vout'], 2**31 - 1)
                key = (txid, vout)
                if key in seen:
                    raise ValueError('duplicate outpoint within a source')
                seen.add(key)
                amount = integer(data['amount'], 2**63 - 1)
                if amount == 0:
                    raise ValueError('active output has zero KAS amount')
                cid = data.get('covenantId')
                if cid is not None:
                    asset(cid)
                script = data.get('scriptPublicKey')
                if not isinstance(script, str) or not re.fullmatch(r'(?:[0-9a-f]{2})+', script):
                    raise ValueError('invalid script bytes')
                if data.get('status') != 'active':
                    raise ValueError('inventory requires indexed active candidates')
                entry = outputs.setdefault(key, {'txid': txid, 'vout': vout, 'observations': []})
                entry['observations'].append({**data, 'amount': str(amount), 'source': source['source']})
            elif kind in ('covenant', 'token', 'order'):
                cid = data.get('covenantId') if kind == 'covenant' else data.get('tokenId')
                target = asset(cid)
                target['evidence'].append(reference)
                template = data.get('record', {}).get('template_name') if kind == 'covenant' else None
                if isinstance(template, str) and template not in target['observedTemplates']:
                    target['observedTemplates'].append(template)
                    target['observedTemplates'].sort()
                if kind == 'order' and data.get('status') == 'open':
                    orders += 1
                    actual_counts['openOrders'] += 1
                if kind == 'token':
                    actual_counts['tokenSummaries'] += 1
                    # Summary references are observations even if the wrapper
                    # has no indexed active outputs or backend lifecycle row.
                    # Older captures use PostgreSQL's JSON bytea representation.
                    wrappers = []
                    for field in ('wrapperId', 'wrapper_id'):
                        value = data.get(field)
                        if value is None:
                            continue
                        if field == 'wrapper_id' and isinstance(value, str) and value.startswith('\\x'):
                            value = value[2:]
                        wrappers.append((field, identifier(value)))
                    if len({value for _, value in wrappers}) > 1:
                        raise ValueError('conflicting token-summary wrapper identifiers')
                    for field, wrapper in wrappers:
                        edge = {**reference, 'pointer': '/' + field,
                                'relationship': 'token-summary-wrapper',
                                'tokenId': cid, 'wrapperId': wrapper, 'verified': False}
                        target['dependencyReferences'].append(edge)
                        asset(wrapper)['referencedBy'].append(edge)
            elif kind == 'counts':
                if declared_counts is not None:
                    raise ValueError('duplicate source counts')
                declared_counts = data
            elif kind == 'identity':
                source_network = observed_network(data) or source_network
                identities.append({**reference, 'data': data})
            elif kind not in ('control', 'serving', 'migrations'):
                raise ValueError('unrecognized source record kind')
        if declared_counts is None or any(declared_counts.get(k) != v for k, v in actual_counts.items()):
            raise ValueError('source record counts do not match its database snapshot')
        observations.append({'source': source['source'], **metadata,
                             'observedNetwork': source_network, 'identityEvidence': identities})

    unbound = []
    conflicts = 0
    for _, entry in sorted(outputs.items()):
        entry['missingFromSources'] = sorted(set(names) - {o['source'] for o in entry['observations']})
        entry['conflictingFields'] = [field for field in OUTPUT_FIELDS if len({
            json.dumps(o.get(field), sort_keys=True, separators=(',', ':')) for o in entry['observations']}) > 1]
        families = {o['covenantId'] for o in entry['observations'] if o.get('covenantId') is not None}
        if entry['conflictingFields']:
            conflicts += 1
        if not families:
            unbound.append(entry)
        for cid in sorted(families):
            target = asset(cid)
            target['outputs'].append(entry)
            if entry['conflictingFields']:
                target['disposition'] = 'conflicting-evidence'

    if not isinstance(backend.get('collections'), dict):
        raise ValueError('backend collection inventory required')
    backend_network = observed_network(backend)
    for collection, rows in backend['collections'].items():
        if not isinstance(rows, list):
            raise ValueError('backend collection must contain document observations')
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                raise ValueError('backend document observation must be an object')
            for cid, pointer, network in backend_ids(row, inherited_network=backend_network):
                asset(cid)['backendReferences'].append({'collection': collection, 'index': index,
                    'pointer': pointer, 'kind': 'unverified-identity-hint',
                    'observedNetwork': network})

    known_network = (TARGET_NETWORK if backend_network == TARGET_NETWORK and
                     all(o['observedNetwork'] == TARGET_NETWORK for o in observations) else None)
    return {'format': 'tn10-preservation-candidates/1', 'network': known_network,
            'targetNetwork': TARGET_NETWORK,
            'anchor': None, 'liveImportAllowed': False,
            'coverage': {'currentStateComplete': False, 'historyComplete': False,
                         'atomicAcrossSources': False, 'nodeVerified': False},
            'observations': observations, 'assets': [assets[k] for k in sorted(assets)],
            'backendObservation': {k: v for k, v in backend.items() if k != 'collections'},
            'unboundOutputs': unbound,
            'summary': {'assetCandidates': len(assets), 'distinctOutpoints': len(outputs),
                        'recognizedProtocolCandidates': sum(any(t.startswith(('KCC20', 'KCOM')) for t in a['observedTemplates']) for a in assets.values()),
                        'conflictingOutpoints': conflicts, 'unboundOutpoints': len(unbound),
                        'indexedOpenOrderObservations': orders}}


def write_private(path, value):
    path = Path(path)
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, 'w') as stream:
        json.dump(value, stream, sort_keys=True, separators=(',', ':'))
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', action='append', required=True, metavar='NAME=JSONL')
    parser.add_argument('--backend', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    sources, evidence = [], []
    for item in args.source:
        name, file = item.split('=', 1)
        if Path(file).stat().st_size > SOURCE_FILE_LIMIT:
            raise ValueError('source exceeds 512 MiB inventory budget')
        raw = Path(file).read_bytes()
        sources.append({'source': name, 'rows': [json.loads(line) for line in raw.splitlines() if line]})
        evidence.append({'source': name, 'file': Path(file).name, 'bytes': len(raw),
                         'sha256': hashlib.sha256(raw).hexdigest()})
    if Path(args.backend).stat().st_size > BACKEND_FILE_LIMIT:
        raise ValueError('backend exceeds 256 MiB inventory budget')
    raw = Path(args.backend).read_bytes()
    result = inventory(sources, json.loads(raw))
    result['evidenceFiles'] = evidence + [{'source': 'backend', 'file': Path(args.backend).name,
                                         'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}]
    write_private(args.output, result)
    print(json.dumps(result['summary'], sort_keys=True))


if __name__ == '__main__':
    main()
