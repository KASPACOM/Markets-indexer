import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from prepare import COVERAGE, prepare, validate

A, B, TOKEN = 'a'*64, 'b'*64, 'c'*64


def transaction(txid, parent=None):
    return {'transaction_id':txid, 'is_accepted':True,
            'accepting_block_hash':'d'*64, 'accepting_block_blue_score':100,
            'inputs':[] if parent is None else [{'previous_outpoint_hash':parent}],
            'outputs':[{'index':0,'script_public_key':'aa20'+'e'*64+'87','amount':100}]}


def bundle():
    return {'format':'kcc20-recovery-candidates/1','network':'testnet-10',
            'tokenId':TOKEN,'coverage':copy.deepcopy(COVERAGE),'covenantIds':[TOKEN],
            'transactions':[{'txid':B,'rest':transaction(B,A)},{'txid':A,'rest':transaction(A)}],
            'currentOutputs':[],'searchedAddresses':[],'missingTransactions':[], 'lookupFailures':[]}


class PrepareTests(unittest.TestCase):
    def test_orders_known_ancestry_including_same_block(self):
        self.assertEqual([x['transaction_id'] for x in validate(bundle())],[A,B])

    def test_signed_bytes_do_not_become_accepted_history(self):
        value=bundle()
        value['transactions'].append({'txid':'f'*64,'safeJson':json.dumps({'id':'f'*64})})
        self.assertEqual(len(validate(value)),2)

    def test_rejects_complete_or_live_import_claim(self):
        for field in COVERAGE:
            value=bundle();value['coverage'][field]=True
            with self.assertRaisesRegex(ValueError,'incomplete'): validate(value)

    def test_rejects_wrong_network(self):
        value=bundle();value['network']='mainnet'
        with self.assertRaisesRegex(ValueError,'TN10'): validate(value)

    def test_rejects_duplicate_or_mismatched_identity(self):
        value=bundle();value['transactions'].append(value['transactions'][0])
        with self.assertRaisesRegex(ValueError,'duplicate'): validate(value)
        value=bundle();value['transactions'][0]['rest']['transaction_id']=A
        with self.assertRaisesRegex(ValueError,'mismatch'): validate(value)

    def test_rejects_unaccepted_and_missing_acceptance_anchor(self):
        for field,replacement in [('is_accepted',False),('accepting_block_hash',None),('accepting_block_blue_score',-1)]:
            value=bundle();value['transactions'][0]['rest'][field]=replacement
            with self.assertRaises(ValueError): validate(value)

    def test_rejects_cycles(self):
        value=bundle();value['transactions'][1]['rest']['inputs']=[{'previous_outpoint_hash':B}]
        with self.assertRaisesRegex(ValueError,'cyclic'): validate(value)

    def test_rejects_utxo_disagreeing_with_transaction(self):
        value=bundle();value['searchedAddresses']=['kaspatest:example']
        value['currentOutputs']=[{'address':'kaspatest:example','outpoint':{'transactionId':A,'index':0},
                                 'amount':'101','scriptPublicKey':{'version':0,'script':'aa20'+'e'*64+'87'}}]
        with self.assertRaisesRegex(ValueError,'disagrees'): validate(value)
        value['currentOutputs'][0]['amount']='100'
        validate(value)
        value['currentOutputs'].append(copy.deepcopy(value['currentOutputs'][0]))
        with self.assertRaisesRegex(ValueError,'duplicate current'): validate(value)

    def test_rejects_resource_overflow(self):
        value=bundle();value['transactions']*=65
        with self.assertRaisesRegex(ValueError,'budget'): validate(value)

    def test_preserves_unavailable_source_evidence(self):
        value=bundle();value['lookupFailures']=[{'txid':'f'*64,'reason':'timeout'}]
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);source=root/'bundle.json';source.write_text(json.dumps(value))
            result=prepare(source,root/'out',hashlib.sha256(source.read_bytes()).hexdigest())
            self.assertEqual(result['lookupFailures'],value['lookupFailures'])
            self.assertEqual(result['observationsSha256'],hashlib.sha256((root/'out'/'observations.json').read_bytes()).hexdigest())

    def test_checksum_is_checked_before_creating_output(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);source=root/'bundle.json';source.write_text(json.dumps(bundle()))
            with self.assertRaisesRegex(ValueError,'checksum'): prepare(source,root/'out','0'*64)
            self.assertFalse((root/'out').exists())
            digest=hashlib.sha256(source.read_bytes()).hexdigest()
            result=prepare(source,root/'out',digest)
            self.assertFalse(result['coverage']['liveImportAllowed'])
            self.assertEqual(result['acceptedTransactionFixtures'],2)
            for path,sha in result['files'].items():
                self.assertEqual(hashlib.sha256((root/'out'/'fixtures'/path).read_bytes()).hexdigest(),sha)
            with self.assertRaises(FileExistsError): prepare(source,root/'out',digest)


if __name__ == '__main__':
    unittest.main()
