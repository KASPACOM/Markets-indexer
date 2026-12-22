"""Bounded read-only wRPC JSON observation of one TN10 selected-parent header."""
import json
import re
import time
from websockets.sync.client import connect

HASH = re.compile(r'^[0-9a-f]{64}$')


def observe(url, timeout=8):
    deadline = time.monotonic() + timeout
    with connect(url, open_timeout=2, close_timeout=1, max_size=65536,
                 max_queue=1, compression=None, proxy=None) as socket:
        counter = 0

        def rpc(method, params):
            nonlocal counter
            counter += 1
            socket.send(json.dumps({'id': counter, 'method': method, 'params': params}))
            response = json.loads(socket.recv(timeout=max(0.001, deadline-time.monotonic())))
            if response.get('id') != counter or response.get('method') != method or response.get('error'):
                raise ValueError('unexpected node response')
            result = response.get('params')
            if not isinstance(result, dict):
                raise ValueError('missing node response')
            return result

        if rpc('getInfo', {}).get('isSynced') is not True:
            raise ValueError('node is not synced')
        dag = rpc('getBlockDagInfo', {})
        block_hash = dag.get('sink')
        if dag.get('network') != 'testnet-10' or not isinstance(block_hash, str) or not HASH.fullmatch(block_hash):
            raise ValueError('unexpected network or node head')
        header = rpc('getBlock', {'hash': block_hash, 'includeTransactions': False})['block']['header']
        if header.get('hash') != block_hash:
            raise ValueError('node header identity mismatch')
        # Score and time belong to the same header, not two moving head samples.
        return {'hash': block_hash, 'score': header['blueScore'], 'timestamp_ms': header['timestamp']}
