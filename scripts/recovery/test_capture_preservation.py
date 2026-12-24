import importlib.util
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('capture', Path(__file__).with_name('capture-preservation.py'))
capture = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(capture)


class CaptureTests(unittest.TestCase):
    def test_failed_process_preserves_partial_without_claiming_capture(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            with self.assertRaises(RuntimeError):
                capture.capture([sys.executable, '-c', 'print("partial");raise SystemExit(1)'], target)
            self.assertFalse(target.exists())
            self.assertEqual(target.with_suffix('.json.partial').read_text(), 'partial\n')

    def test_size_budget_is_enforced_during_write(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            with self.assertRaises(RuntimeError):
                capture.capture([sys.executable, '-c', 'import os;os.write(1,b"x"*10000);os.write(1,b"x")'], target, maximum=100)
            self.assertFalse(target.exists())
            self.assertLessEqual(target.with_suffix('.json.partial').stat().st_size, 100)

    def test_successful_capture_is_private_and_append_only(self):
        previous = os.umask(0o022)
        self.addCleanup(os.umask, previous)
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.json'
            capture.capture([sys.executable, '-c', 'print("{}")'], target)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                capture.capture([sys.executable, '-c', 'print("{}")'], target)

    def test_unidentified_jsonl_cannot_be_sealed(self):
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'source.jsonl'
            target.write_text('{"kind":"output"}\n{"kind":"counts"}\n')
            with self.assertRaisesRegex(ValueError, 'missing observation header'):
                capture.seal_jsonl(target)

    def test_completion_trailer_cannot_exceed_merger_budget(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'source.jsonl'
            raw = '{"kind":"observation"}\n{"kind":"counts"}\n'
            path.write_text(raw)
            with patch.object(capture, 'SOURCE_FILE_LIMIT', len(raw.encode())):
                with self.assertRaisesRegex(ValueError, 'byte budget'):
                    capture.seal_jsonl(path)
            self.assertEqual(path.read_text(), raw)
            trailer = json.dumps({'kind': 'complete', 'data': {'rows': 1}}) + '\n'
            limit = len((raw + trailer).encode())
            with patch.object(capture, 'SOURCE_FILE_LIMIT', limit):
                capture.seal_jsonl(path)
            self.assertEqual(path.stat().st_size, limit)
            self.assertEqual(path.read_text(), raw + trailer)

    def test_archived_fee_ticket_projection_retains_candidate_identities(self):
        document = {'rootId': '44' * 32, 'utilityTokenId': '55' * 32,
                    'supportedMarketIds': ['66' * 32], 'signedBody': 'omitted',
                    'tokenIdentity': {'canonicalCovenantId': '77' * 32, 'signedBody': 'omitted'},
                    'feeSetup': {'transactions': [{'signedTransactionJson': 'omitted',
                        'outputHints': {'contractOutputs': [{'covenantIdHex': '88' * 32,
                            'signedBody': 'omitted'}, {'covenantIdHex': '99' * 32}]}}]}}
        harness = r'''
const vm=require('node:vm');
const input=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
const name=input.collectionName||'fee_ticket_roots__pre_hetzner_fixture';
function project(value,paths){
 if(paths.some(path=>path.length===0))return value;
 if(Array.isArray(value))return value.map(item=>project(item,paths));
 if(!value||typeof value!=='object')return value;
 return Object.fromEntries(Object.entries(value).filter(([key])=>paths.some(path=>path[0]===key))
  .map(([key,child])=>[key,project(child,paths.filter(path=>path[0]===key).map(path=>path.slice(1)))]));
}
const db={databaseName:'fixture',listCollections:()=>({toArray:async()=>[{name}]}),
 collection:()=>({estimatedDocumentCount:async()=>1,find:(_, {projection})=>{
  const paths=Object.keys(projection).filter(key=>projection[key]===1);
  if(paths.some(a=>paths.some(b=>a!==b&&b.startsWith(a+'.'))))throw Error('Mongo projection path collision');
  const document=project(input.document,Object.keys(projection).filter(key=>projection[key]===1).map(key=>key.split('.')));
  return {sort(){return this},batchSize(){return this},maxTimeMS(){return this},
   async close(){},async *[Symbol.asyncIterator](){yield document}};
 }})};
class MongoClient{async connect(){} db(){return db} async close(){}}
vm.runInNewContext(input.script,{
 require:name=>{if(name!=='mongodb')throw Error('unexpected module');return {MongoClient,BSON:{EJSON:{serialize:x=>x}}}},
 process:{env:{},stdout:process.stdout,exit:code=>{process.exitCode=code}},
 Buffer,console:{error:()=>{}}
});
'''
        result = subprocess.run(['node', '-e', harness], input=json.dumps(
            {'script': capture.BACKEND, 'document': document}), text=True,
            capture_output=True, check=True, timeout=10)
        backend = json.loads(result.stdout)
        archived = backend['collections']['fee_ticket_roots__pre_hetzner_fixture'][0]
        self.assertNotIn('signedBody', archived)
        self.assertNotIn('omitted', json.dumps(archived))
        for field in ('rootId', 'utilityTokenId', 'supportedMarketIds'):
            self.assertEqual(archived[field], document[field])
        from preservation import inventory
        source = {'source': 'canonical', 'rows': [
            {'kind': 'observation', 'data': {'database': 'canonical',
             'observedAt': '2026-12-23T00:00:00Z', 'repeatableRead': True}},
            {'kind': 'counts', 'data': {'activeOutputs': 0, 'tokenSummaries': 0, 'openOrders': 0}},
            {'kind': 'complete', 'data': {'rows': 1}}]}
        merged = inventory([source], backend)
        self.assertEqual({a['covenantId'] for a in merged['assets']},
                         {'44' * 32, '55' * 32, '66' * 32, '77' * 32, '88' * 32, '99' * 32})
        for key in ('network', 'networkId', 'network_id'):
            with self.subTest(networkField=key):
                result = subprocess.run(['node', '-e', harness], input=json.dumps(
                    {'script': capture.BACKEND, 'document': {**document, key: 'mainnet'}}),
                    text=True, capture_output=True, check=True, timeout=10)
                with self.assertRaisesRegex(ValueError, 'network'):
                    inventory([source], json.loads(result.stdout))
        for collection in ('fee_ticket_roots', 'fee_ticket_roots__pre_hetzner_fixture'):
            for depth in range(4):
                for key in ('network', 'networkId', 'network_id'):
                    with self.subTest(collection=collection, depth=depth, key=key):
                        candidate = json.loads(json.dumps(document))
                        candidate['network'] = 'testnet-10'
                        scope = candidate['feeSetup']
                        if depth >= 1: scope = scope['transactions'][0]
                        if depth >= 2: scope = scope['outputHints']
                        if depth >= 3: scope = scope['contractOutputs'][0]
                        scope[key] = 'mainnet'
                        result = subprocess.run(['node', '-e', harness], input=json.dumps(
                            {'script': capture.BACKEND, 'document': candidate, 'collectionName': collection}),
                            text=True, capture_output=True, check=True, timeout=10)
                        with self.assertRaisesRegex(ValueError, 'network'):
                            inventory([source], json.loads(result.stdout))

    def test_runtime_capture_records_removed_frozen_containers(self):
        def fake_run(args, **kwargs):
            if args[:3] == ['docker', 'ps', '-a']:
                return 'markets-postgres\n'
            if args[:2] == ['docker', 'inspect']:
                return json.dumps([{'Name': '/markets-postgres', 'Image': 'sha256:example',
                    'Config': {'Image': 'postgres:16', 'Env': ['POSTGRES_PASSWORD=private-value']},
                    'State': {'Status': 'running'}, 'Mounts': [],
                    'HostConfig': {'NetworkMode': 'bridge', 'PortBindings': {}}}])
            return ''
        result = io.StringIO()
        with patch.object(subprocess, 'check_output', side_effect=fake_run), contextlib.redirect_stdout(result):
            exec(capture.RUNTIME, {})
        data = json.loads(result.getvalue())
        self.assertEqual([x['name'] for x in data['containers'] if x.get('absent')],
                         ['markets-api', 'markets-writer', 'markets-repair'])
        self.assertNotIn('private-value', result.getvalue())


    def test_serving_network_identity_survives_capture_into_merger(self):
        from preservation import inventory
        with tempfile.TemporaryDirectory() as root:
            destination = Path(root) / 'capture'
            def fake_capture(args, path, input_text=None, **kwargs):
                if path.suffix == '.jsonl':
                    database = path.stem
                    rows = [
                        {'kind': 'observation', 'data': {'database': database,
                         'observedAt': '2026-12-24T00:00:00Z', 'repeatableRead': True}},
                        {'kind': 'counts', 'data': {'activeOutputs': 0, 'tokenSummaries': 0, 'openOrders': 0}}]
                    if "'kind','identity'" in input_text:
                        rows.append({'kind': 'identity', 'data': {'network':
                            'mainnet' if database == 'markets_serving_a' else 'testnet-10'}})
                    path.write_text(''.join(json.dumps(r) + '\n' for r in rows))
                else:
                    path.write_text(json.dumps({'collections': {}} if path.name == 'backend.json' else {}))
            with patch.object(capture, 'capture', side_effect=fake_capture), \
                    patch('sys.argv', ['capture', '--output', str(destination)]), contextlib.redirect_stdout(io.StringIO()):
                capture.main()
            sources = [{'source': p.stem, 'rows': [json.loads(l) for l in p.read_text().splitlines()]}
                       for p in destination.glob('*.jsonl')]
            with self.assertRaisesRegex(ValueError, 'network'):
                inventory(sources, {'collections': {}})

if __name__ == '__main__':
    unittest.main()
